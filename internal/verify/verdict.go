// Package verify checks the documents changed after a given moment, and the database schema,
// between the source and the target of a replication under live writes.
package verify

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// maxDiffFields is how many field names diffFields returns for the log.
const maxDiffFields = 10

// result is the verdict on one key.
type result int

const (
	matched result = iota // the target matches the source
	defect                // the source did not change, the target differs
	hot                   // the source changed during the check: repeat
)

// verdict compares the target document D with two reads of the source: S1 (before the wait for the
// checkpoint, time T1) and S2 (after the read of D, time T2). nil means that there is no document;
// it is an ordinary value, this is how extra documents and deletions that did not arrive are
// caught. eventInWindow means that the key has an event in (T1, T2]: then S1 == S2 does not mean
// that the source did not change (ABA), and a mismatch is not a defect.
//
// The comparison is byte for byte: the replicator writes fullDocument as a replace, the field order
// is preserved.
func verdict(s1, d, s2 bson.Raw, eventInWindow bool) result {
	switch {
	case bytes.Equal(d, s1), bytes.Equal(d, s2):
		return matched
	case bytes.Equal(s1, s2) && !eventInWindow:
		return defect
	default:
		return hot
	}
}

// sampled reports whether the key is taken into a sample of the share p: the first 8 bytes of
// sha256 of the type and the value of _id, as uint64, are less than p·2⁶⁴. The decision depends
// only on _id, so the same keys are selected after a restart.
func sampled(id bson.RawValue, p float64) bool {
	if p >= 1 {
		return true
	}
	sum := sha256.Sum256(append([]byte{byte(id.Type)}, id.Value...))
	return float64(binary.BigEndian.Uint64(sum[:8])) < p*0x1p64
}

// diffFields returns the names of the top-level fields that differ or exist in only one of the
// documents, at most maxDiffFields: first the fields of src in its order, then the extra fields of
// dst in its order. Documents that differ only in the field order give an empty list.
func diffFields(src, dst bson.Raw) []string {
	// the documents were read from the server and can be parsed; on an error Elements returns nil,
	// and the fields of the other side get into the diff
	srcEls, _ := src.Elements()
	dstEls, _ := dst.Elements()
	var diff []string
	for _, el := range srcEls {
		v, err := dst.LookupErr(el.Key())
		if err != nil || !v.Equal(el.Value()) {
			diff = append(diff, el.Key())
		}
	}
	for _, el := range dstEls {
		if _, err := src.LookupErr(el.Key()); err != nil {
			diff = append(diff, el.Key())
		}
	}
	if len(diff) > maxDiffFields {
		diff = diff[:maxDiffFields]
	}
	return diff
}
