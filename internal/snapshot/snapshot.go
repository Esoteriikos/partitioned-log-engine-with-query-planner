// Package snapshot copies a store's sealed segments to object storage and
// builds a new store from such a copy.
//
// A snapshot is a set of objects under one prefix:
//
//	<prefix>/<name>/segments/...   the segment files, unchanged
//	<prefix>/<name>/SNAPSHOT.json  the list of them with sizes and SHA-256
//
// SNAPSHOT.json is written last. A copy that was interrupted has none, so it
// can never be mistaken for a complete snapshot.
package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/parallel"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
)

// Store is the object storage a snapshot needs.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	List(ctx context.Context, prefix string) ([]string, error)
}

const (
	indexName = "SNAPSHOT.json"
	transfers = 8 // files copied at a time
)

// File is one object of a snapshot.
type File struct {
	engine.SegmentEntry
	SHA256 string `json:"sha256"`
}

// Index describes a snapshot.
type Index struct {
	Name    string    `json:"name"`
	Created time.Time `json:"created"`
	StoreID string    `json:"store_id"`
	// Through is the WAL sequence up to which the snapshot is complete. A
	// store restored from it carries on, or follows a primary, from there.
	Through uint64 `json:"through"`
	Rows    int    `json:"rows"`
	Bytes   int64  `json:"bytes"`
	Files   []File `json:"files"`
}

// Create seals the engine's active segments and uploads every segment. Lines
// ingested while it runs are left for the next snapshot.
func Create(ctx context.Context, e *engine.Engine, s Store, prefix string) (*Index, error) {
	_, through, err := e.SealThrough()
	if err != nil {
		return nil, err
	}
	m := e.Manifest()
	now := time.Now().UTC()
	ix := &Index{Name: now.Format("20060102T150405.000000000Z"), Created: now, StoreID: e.StoreID(), Through: through}
	base := path.Join(prefix, ix.Name)
	for _, se := range m.Segments {
		if se.MinSeq > through {
			continue // written since
		}
		ix.Files = append(ix.Files, File{SegmentEntry: se})
		ix.Rows += se.Rows
		ix.Bytes += se.Bytes
	}
	if err := parallel.Each(len(ix.Files), transfers, func(i int) (err error) {
		f := &ix.Files[i]
		if f.SHA256, err = upload(ctx, s, path.Join(base, f.Path), filepath.Join(e.Dir(), filepath.FromSlash(f.Path))); err != nil {
			return fmt.Errorf("snapshot: %s: %w", f.Path, err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(ix, "", " ")
	if err != nil {
		return nil, err
	}
	if err := s.Put(ctx, path.Join(base, indexName), bytes.NewReader(data), int64(len(data))); err != nil {
		return nil, fmt.Errorf("snapshot: index: %w", err)
	}
	return ix, nil
}

func upload(ctx context.Context, s Store, key, file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	h := sha256.New()
	if err := s.Put(ctx, key, io.TeeReader(f, h), st.Size()); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// List names the complete snapshots under prefix, oldest first.
func List(ctx context.Context, s Store, prefix string) ([]string, error) {
	keys, err := s.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, k := range keys {
		if path.Base(k) == indexName {
			names = append(names, path.Base(path.Dir(k)))
		}
	}
	sort.Strings(names)
	return names, nil
}

// Restore builds a store in dir from a snapshot; an empty name means the
// newest. dir must not exist or be empty. Files are checked against their
// SHA-256 and opened as segments, and the manifest is written last, so a
// restore that fails leaves nothing an engine would serve.
func Restore(ctx context.Context, s Store, prefix, name, dir string) (*Index, error) {
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		return nil, fmt.Errorf("restore: %s is not empty", dir)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if name == "" {
		names, err := List(ctx, s, prefix)
		if err != nil {
			return nil, err
		}
		if len(names) == 0 {
			return nil, fmt.Errorf("restore: no complete snapshot under %q", prefix)
		}
		name = names[len(names)-1]
	}
	base := path.Join(prefix, name)
	rc, err := s.Get(ctx, path.Join(base, indexName))
	if err != nil {
		return nil, fmt.Errorf("restore: %s: %w", name, err)
	}
	var ix Index
	err = json.NewDecoder(rc).Decode(&ix)
	rc.Close()
	if err != nil {
		return nil, fmt.Errorf("restore: %s: %w", name, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := vfs.OS.SyncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
		return nil, err
	}
	m := engine.Manifest{SealedThrough: ix.Through, Updated: time.Now().UTC()}
	for _, f := range ix.Files {
		// the path comes from the bucket: keep it inside dir
		if !strings.HasPrefix(f.Path, "segments/") || !filepath.IsLocal(filepath.FromSlash(f.Path)) {
			return nil, fmt.Errorf("restore: refusing path %q", f.Path)
		}
		m.Segments = append(m.Segments, f.SegmentEntry)
	}
	if err := parallel.Each(len(ix.Files), transfers, func(i int) error {
		f := ix.Files[i]
		file := filepath.Join(dir, filepath.FromSlash(f.Path))
		err := vfs.MkdirAll(vfs.OS, dir, filepath.Dir(file))
		if err == nil {
			err = download(ctx, s, path.Join(base, f.Path), file, f.SHA256)
		}
		if err == nil {
			err = vfs.OS.SyncDir(filepath.Dir(file))
		}
		if err != nil {
			return fmt.Errorf("restore: %s: %w", f.Path, err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if err := vfs.WriteFile(vfs.OS, filepath.Join(dir, "STORE_ID"), []byte(ix.StoreID+"\n")); err != nil {
		return nil, err
	}
	return &ix, engine.WriteManifest(vfs.OS, dir, m)
}

func download(ctx context.Context, s Store, key, file, want string) error {
	rc, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	defer rc.Close()
	f, err := os.Create(file)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(f, h), rc)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("checksum %s, expected %s", got, want)
	}
	r, err := segment.Open(file)
	if err != nil {
		return err
	}
	return r.Close()
}
