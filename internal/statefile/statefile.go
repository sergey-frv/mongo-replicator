// Package statefile is the state file of a process on the machine: path, reading and writing,
// moving aside, and the traffic summary of a directory.
package statefile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// ErrCorrupt means that the state file cannot be parsed as JSON.
var ErrCorrupt = errors.New("state file is corrupt")

// DefaultActiveFor is the activity window: a file updated no longer ago than this is considered the
// file of a running process (the replicator's writer updates it every 10 s).
const DefaultActiveFor = 30 * time.Second

// State is the content of the state file of a process on the machine.
type State struct {
	DB        string       `json:"db"`
	DstDB     string       `json:"dst_db"`
	Cluster   string       `json:"cluster"`
	Owner     string       `json:"owner"`
	StartedAt time.Time    `json:"started_at"`
	UpdatedAt time.Time    `json:"updated_at"`
	Traffic   traffic.Info `json:"traffic"`
}

// Machine is the traffic summary of the state files in a directory.
type Machine struct {
	At        time.Time    // time of the summary
	Processes int          // state files
	Active    int          // of them, updated no longer than activeFor ago (Summary)
	Traffic   traffic.Info // sum of the traffic accumulated in the files
}

// ClusterKey is the cluster key from the URI as written: the resolved hosts are not suitable,
// because SRV with srvMaxHosts gives a random subset, and replacing a node would change the key.
// For mongodb+srv it is "srv:<host>"; for mongodb, the hosts of the string in lower case, with the
// default port 27017, sorted and separated by commas. The parsing is done on the string: net/url
// may fail to parse a multi-host URI.
func ClusterKey(uri string) string {
	scheme, rest := "", uri
	if i := strings.Index(uri, "://"); i >= 0 {
		scheme, rest = strings.ToLower(uri[:i]), uri[i+len("://"):]
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 { // "/" does not occur in a password, "?" does
		rest = rest[:i]
	}
	if i := strings.LastIndexByte(rest, '@'); i >= 0 {
		rest = rest[i+1:]
	}
	if i := strings.IndexByte(rest, '?'); i >= 0 {
		rest = rest[:i]
	}
	rest = strings.ToLower(rest)
	if scheme == "mongodb+srv" {
		return "srv:" + rest
	}
	var hosts []string
	for h := range strings.SplitSeq(rest, ",") {
		if h == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(strings.Trim(h, "[]"), "27017")
		}
		hosts = append(hosts, h)
	}
	slices.Sort(hosts)
	return strings.Join(hosts, ",")
}

// Path is the path of the state file of a process in the directory dir and the key of the target cluster
// (Config.StateFile, Config.Cluster), from the target database and the target URI as written.
func Path(dir, dstDB, dstURI string) (path, cluster string) {
	name, cluster := Name(dstDB, dstURI)
	return filepath.Join(dir, name), cluster
}

// Name is the name of the state file of a process without the directory, and the key of the target
// cluster: "<dst-db>.<8 hex sha256(ClusterKey(dstURI))>.json".
func Name(dstDB, dstURI string) (name, cluster string) {
	cluster = ClusterKey(dstURI)
	sum := sha256.Sum256([]byte(cluster))
	return dstDB + "." + hex.EncodeToString(sum[:4]) + ".json", cluster
}

// Load reads the state file; a missing file is the error fs.ErrNotExist.
func Load(path string) (State, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the path comes from --state-dir
	if err != nil {
		return State{}, fmt.Errorf("read state file: %w", err)
	}
	var s State
	if err := json.Unmarshal(b, &s); err != nil {
		return State{}, fmt.Errorf("%w: %s: %v", ErrCorrupt, path, err)
	}
	return s, nil
}

// Write replaces the whole state file (WriteJSON). The mode is 0640: in a shared --state-dir the
// users of one group build the summary from each other's files.
func Write(path string, s State) error {
	if err := WriteJSON(path, s, 0o640); err != nil {
		return fmt.Errorf("state file: %w", err)
	}
	return nil
}

// WriteJSON replaces the whole file path with the JSON of v and the mode perm: a temporary file in
// the same directory, Sync, Rename, Sync of the directory; after a failure either the old or the
// new content remains.
func WriteJSON(path string, v any, perm os.FileMode) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := writeTemp(dir, "."+filepath.Base(path)+".tmp-*", b, perm)
	if err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	d, err := os.Open(dir) //nolint:gosec // the directory comes from --state-dir
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// writeTemp writes b to a temporary file in the directory dir with the mode perm (CreateTemp
// creates 0600) and Sync, and returns its path; on an error the file is removed.
func writeTemp(dir, pattern string, b []byte, perm os.FileMode) (string, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", err
	}
	err = f.Chmod(perm)
	if err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// MoveAside renames the file to "<path>.<reason>-<UTC time>" (corrupt, mismatch): the accumulated
// history is not erased, and the file is no longer included in the summary.
// If the name is taken (a second move within a second), it is an error: Rename would replace the
// file moved earlier. The check and Rename are not atomic, but moves of one file are separated by
// the lease: the path of the file is determined by the target database and the target cluster.
func MoveAside(path, reason string) (string, error) {
	to := path + "." + reason + "-" + time.Now().UTC().Format("20060102T150405Z")
	if _, err := os.Lstat(to); !errors.Is(err, fs.ErrNotExist) {
		if err == nil {
			err = fmt.Errorf("%s: %w", to, fs.ErrExist)
		}
		return "", fmt.Errorf("state file: %w", err)
	}
	if err := os.Rename(path, to); err != nil {
		return "", fmt.Errorf("state file: %w", err)
	}
	return to, nil
}

// Summary sums up the traffic of the *.json files in the directory; unreadable files are skipped
// with a WARN, files that disappeared after the listing silently. Active means updated no longer
// than activeFor before now. The listing uses ReadDir, not Glob: Glob would treat "[", "*" and "?"
// in the directory path as a pattern.
func Summary(dir string, now time.Time, activeFor time.Duration) (Machine, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return Machine{}, fmt.Errorf("traffic summary: %w", err)
	}
	mt := Machine{At: now}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		p := filepath.Join(dir, e.Name())
		s, err := Load(p)
		if errors.Is(err, fs.ErrNotExist) { // removed or moved aside after the listing
			continue
		}
		if err != nil {
			log.Warn().Err(err).Str("file", p).Msg("state file skipped in the summary")
			continue
		}
		mt.Processes++
		if now.Sub(s.UpdatedAt) < activeFor {
			mt.Active++
		}
		mt.Traffic = mt.Traffic.Add(s.Traffic)
	}
	return mt, nil
}
