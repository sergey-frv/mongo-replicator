package verify

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// codeNamespaceNotFound means that the collection was dropped between listCollections and
// listIndexes.
const codeNamespaceNotFound = 26

// Internal fields that the server fills in itself and that always differ between clusters, and
// fields that depend on the server version. The list is extended based on the result of the first
// --schema-only on the stand.
var (
	// collection info: every collection has its own uuid, readOnly is the mode of the node
	infoDropFields = []string{"uuid", "readOnly"}
	// index specification: v is the version of the index format, ns exists only on old servers
	indexDropFields = []string{"v", "ns"}
	// collation (in the collection options and in an index): version is the ICU version of the server
	collationDropFields = []string{"version"}
)

// SchemaDiff is a schema mismatch of one collection or view.
type SchemaDiff struct {
	NS     string // namespace of the source
	Reason string
	// Known means a known limitation, not a defect: the collection was created after the start of
	// the verification, and the replicator does not carry over the options of create (and does not
	// create a view).
	Known bool
}

// collSchema is a normalized collection: the top-level fields of the documents are sorted, the
// internal and version fields are removed.
type collSchema struct {
	typ     string              // collection, view
	options bson.Raw            // options from listCollections
	info    bson.Raw            // info from listCollections without infoDropFields
	indexes map[string]bson.Raw // by index name; a view has no indexes
}

// collInfo is a collection from listCollections and its indexes from listIndexes, as the server
// returned them.
type collInfo struct {
	spec    bson.Raw
	indexes []bson.Raw
}

// checkSchema compares the schema of the source database srcDB and the target database dstDB: the
// collections, their type, options and indexes, and the views. created holds the collections
// created in the stream after the start of the verification: a mismatch of their options is a known
// limitation. The mismatches are listed by source namespaces in the order of names.
func checkSchema(ctx context.Context, src, dst *mongo.Client, srcDB, dstDB string, created map[string]bool) ([]SchemaDiff, error) {
	srcSchema, err := readSchema(ctx, src, srcDB)
	if err != nil {
		return nil, fmt.Errorf("source schema: %w", err)
	}
	dstSchema, err := readSchema(ctx, dst, dstDB)
	if err != nil {
		return nil, fmt.Errorf("target schema: %w", err)
	}
	return compareSchema(srcDB, srcSchema, dstSchema, created), nil
}

// schemaTries is the number of attempts of the final schema check after the checkpoint.
const schemaTries = 3

// finalSchema is the final schema check. A mismatch may be a lag of the replicator: DDL of the
// source that it has not applied yet. So on a mismatch the schema is checked again after the
// checkpoint (schemaAfterCkpt). If that did not work out (the checkpoint did not reach the source
// schema, the schema was changing, a read error), the result is a WARN and the mismatches of the
// first read.
func (v *Verifier) finalSchema(ctx context.Context) ([]SchemaDiff, error) {
	diffs, err := checkSchema(ctx, v.src, v.dst, v.cfg.DB, v.cfg.DstDB, v.created)
	if err != nil || !slices.ContainsFunc(diffs, func(d SchemaDiff) bool { return !d.Known }) {
		return diffs, err
	}
	log.Info().Msg("schema: mismatches found, checking again when the checkpoint passes the source schema")
	for range schemaTries {
		settled, ok, err := v.schemaAfterCkpt(ctx)
		if err != nil {
			log.Warn().Err(err).Msg("schema: recheck failed")
			break
		}
		if ok {
			return settled, nil
		}
	}
	log.Warn().Msg("schema: mismatches may be caused by the replicator lag, recheck: mongo-replicator verify --schema-only")
	return diffs, nil
}

// schemaAfterCkpt reads the source schema, waits until the checkpoint passes the source time after
// the read (the replicator has applied all the DDL that the read saw), reads the target schema and
// then the source schema again. ok=false means that the source schema changed between the reads:
// the target could have already applied the DDL of this window, while the first read of the source
// did not see it.
func (v *Verifier) schemaAfterCkpt(ctx context.Context) (_ []SchemaDiff, ok bool, err error) {
	before, err := readSchema(ctx, v.src, v.cfg.DB)
	if err != nil {
		return nil, false, fmt.Errorf("source schema: %w", err)
	}
	ts, err := srcTime(ctx, v.src)
	if err != nil {
		return nil, false, fmt.Errorf("source time: %w", err)
	}
	err = v.waitCkptAfter(ctx, ts)
	if err != nil {
		return nil, false, err
	}
	dstSchema, err := readSchema(ctx, v.dst, v.cfg.DstDB)
	if err != nil {
		return nil, false, fmt.Errorf("target schema: %w", err)
	}
	after, err := readSchema(ctx, v.src, v.cfg.DB)
	if err != nil {
		return nil, false, fmt.Errorf("source schema: %w", err)
	}
	if len(compareSchema(v.cfg.DB, before, after, nil)) > 0 {
		return nil, false, nil
	}
	return compareSchema(v.cfg.DB, after, dstSchema, v.created), true, nil
}

// waitCkptAfter polls the checkpoint every pollEvery until its position becomes strictly later than
// ts (everything up to and including ts is applied).
func (v *Verifier) waitCkptAfter(ctx context.Context, ts bson.Timestamp) error {
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	for {
		pos, ok, err := v.readCkpt(ctx)
		switch {
		case errors.Is(err, replicator.ErrDBMismatch):
			return err
		case err == nil && ok && pos.After(ts):
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("checkpoint did not pass the source time: %w", ctx.Err())
		case <-t.C:
		}
	}
}

// readSchema reads from the primary the collections of the database db (without system.* and the
// reserved checkpoint collection) and the indexes of every ordinary collection.
func readSchema(ctx context.Context, c *mongo.Client, db string) (map[string]collSchema, error) {
	d := c.Database(db, options.Database().SetReadPreference(readpref.Primary()))
	cur, err := d.ListCollections(ctx, bson.M{
		"name": bson.M{"$not": bson.Regex{Pattern: `^system\.`}, "$ne": replicator.CheckpointColl},
	})
	if err != nil {
		return nil, fmt.Errorf("listCollections: %w", err)
	}
	var specs []bson.Raw
	if err = cur.All(ctx, &specs); err != nil {
		return nil, fmt.Errorf("listCollections: %w", err)
	}
	colls := make([]collInfo, 0, len(specs))
	for _, spec := range specs {
		ci := collInfo{spec: spec}
		name, _ := spec.Lookup("name").StringValueOK()
		if typ, _ := spec.Lookup("type").StringValueOK(); typ == "collection" {
			ci.indexes, err = listIndexes(ctx, d.Collection(name))
			var se mongo.ServerError
			if errors.As(err, &se) && se.HasErrorCode(codeNamespaceNotFound) {
				continue // dropped after listCollections: it no longer exists
			}
			if err != nil {
				return nil, fmt.Errorf("listIndexes %s: %w", name, err)
			}
		}
		colls = append(colls, ci)
	}
	return normalize(colls)
}

func listIndexes(ctx context.Context, coll *mongo.Collection) ([]bson.Raw, error) {
	cur, err := coll.Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	var specs []bson.Raw
	err = cur.All(ctx, &specs)
	return specs, err
}

// normalize brings the responses of listCollections and listIndexes to a form for comparison.
// idIndex from listCollections is not needed: the index _id_ is in listIndexes.
func normalize(colls []collInfo) (map[string]collSchema, error) {
	out := make(map[string]collSchema, len(colls))
	for _, ci := range colls {
		var c struct {
			Name    string   `bson:"name"`
			Type    string   `bson:"type"`
			Options bson.Raw `bson:"options"`
			Info    bson.Raw `bson:"info"`
		}
		if err := bson.Unmarshal(ci.spec, &c); err != nil {
			return nil, fmt.Errorf("listCollections: %w", err)
		}
		s := collSchema{typ: c.Type, indexes: make(map[string]bson.Raw, len(ci.indexes))}
		var err error
		if s.options, err = normalizeDoc(c.Options); err != nil {
			return nil, fmt.Errorf("options of %s: %w", c.Name, err)
		}
		if s.info, err = normalizeDoc(c.Info, infoDropFields...); err != nil {
			return nil, fmt.Errorf("info %s: %w", c.Name, err)
		}
		for _, spec := range ci.indexes {
			name, _ := spec.Lookup("name").StringValueOK()
			if s.indexes[name], err = normalizeDoc(spec, indexDropFields...); err != nil {
				return nil, fmt.Errorf("index %s.%s: %w", c.Name, name, err)
			}
		}
		out[c.Name] = s
	}
	return out, nil
}

// normalizeDoc removes the top-level fields drop and sorts the remaining ones by name; in a nested
// collation it removes collationDropFields. The order of deeper fields is not touched: it is
// significant in an index key and in a pipeline. An empty doc (the field is not in the response)
// gives an empty document.
func normalizeDoc(doc bson.Raw, drop ...string) (bson.Raw, error) {
	if len(doc) == 0 {
		return bson.Marshal(bson.D{})
	}
	els, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	d := make(bson.D, 0, len(els))
	for _, el := range els {
		if slices.Contains(drop, el.Key()) {
			continue
		}
		v := el.Value()
		if coll, ok := v.DocumentOK(); ok && el.Key() == "collation" {
			if v, err = withoutFields(coll, collationDropFields); err != nil {
				return nil, fmt.Errorf("collation: %w", err)
			}
		}
		d = append(d, bson.E{Key: el.Key(), Value: v})
	}
	slices.SortFunc(d, func(a, b bson.E) int { return cmp.Compare(a.Key, b.Key) })
	return bson.Marshal(d)
}

// withoutFields returns the document doc without the fields drop, the order of the others is preserved.
func withoutFields(doc bson.Raw, drop []string) (bson.RawValue, error) {
	els, err := doc.Elements()
	if err != nil {
		return bson.RawValue{}, err
	}
	d := make(bson.D, 0, len(els))
	for _, el := range els {
		if !slices.Contains(drop, el.Key()) {
			d = append(d, bson.E{Key: el.Key(), Value: el.Value()})
		}
	}
	b, err := bson.Marshal(d)
	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: b}, err
}

// compareSchema compares normalized schemas; the ns of the mismatches is in the database srcDB.
func compareSchema(srcDB string, src, dst map[string]collSchema, created map[string]bool) []SchemaDiff {
	var diffs []SchemaDiff
	for _, name := range unionKeys(src, dst) {
		ns := srcDB + "." + name
		s, inSrc := src[name]
		d, inDst := dst[name]
		switch {
		case !inDst:
			// the replicator does not create a view that appears in the stream
			diffs = append(diffs, SchemaDiff{NS: ns, Reason: "missing on the target", Known: created[name] && s.typ == "view"})
		case !inSrc:
			diffs = append(diffs, SchemaDiff{NS: ns, Reason: "extra on the target"})
		default:
			diffs = append(diffs, compareColl(ns, s, d, created[name])...)
		}
	}
	return diffs
}

// compareColl compares one collection that exists on both sides. created means that the collection
// was created in the stream: a mismatch of the type and options is a known limitation; the
// replicator carries over indexes, and a mismatch of them is a defect.
func compareColl(ns string, s, d collSchema, created bool) []SchemaDiff {
	var diffs []SchemaDiff
	if s.typ != d.typ {
		return append(diffs, SchemaDiff{NS: ns, Known: created,
			Reason: fmt.Sprintf("type differs: source %s, target %s", s.typ, d.typ)})
	}
	fields := diffFields(s.options, d.options)
	for _, f := range diffFields(s.info, d.info) {
		fields = append(fields, "info."+f)
	}
	if len(fields) > 0 {
		diffs = append(diffs, SchemaDiff{NS: ns, Known: created,
			Reason: "options differ: " + strings.Join(fields, ", ")})
	}

	for _, name := range unionKeys(s.indexes, d.indexes) {
		si, inSrc := s.indexes[name]
		di, inDst := d.indexes[name]
		reason := ""
		switch {
		case !inDst:
			reason = "missing on the target"
		case !inSrc:
			reason = "extra on the target"
		case !bytes.Equal(si, di):
			reason = "differs: " + strings.Join(diffFields(si, di), ", ")
		default:
			continue
		}
		diffs = append(diffs, SchemaDiff{NS: ns, Reason: "index " + name + ": " + reason})
	}
	return diffs
}

// unionKeys returns the names from both maps in order.
func unionKeys[V any](a, b map[string]V) []string {
	names := slices.Collect(maps.Keys(a))
	for k := range b {
		if _, ok := a[k]; !ok {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	return names
}
