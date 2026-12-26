// Package vfstest has a disk in memory whose power can be cut. After a cut
// it keeps only what the rules of fsync promise, plus an arbitrary part of
// the rest, which is what a real disk may do.
package vfstest

import (
	"errors"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
)

// ErrPowerOff is what every call returns once the power is cut.
var ErrPowerOff = errors.New("vfstest: the power is off")

// Loss says what happens to writes that were not synced when power is cut.
type Loss int

const (
	LoseAll     Loss = iota // nothing unsynced survives
	KeepAll                 // everything does
	KeepPrefix              // the oldest changes survive, the last one in part
	KeepSectors             // any subset of names and 512-byte sectors survives
	Losses                  // the number of kinds
)

func (l Loss) String() string { return [...]string{"lose all", "keep all", "prefix", "sectors"}[l] }

const sector = 512

// Disk is a vfs.FS in memory.
type Disk struct {
	mu   sync.Mutex
	root *inode
	ops  int // changes and syncs so far
	cut  int // power fails at this one; 0 for never
	off  bool
}

type inode struct {
	dir bool

	data, safe []byte // now, and as of the last sync
	writes     []write

	names, safeNames map[string]*inode
	changes          []change
}

// write is a change to a file since its last sync.
type write struct {
	off      int64
	data     []byte
	truncate bool // to off
}

// change is a change to a directory since its last sync. A rename is one
// change, so it happens in full or not at all.
type change struct {
	remove string
	add    string
	node   *inode
}

func newDir() *inode {
	return &inode{dir: true, names: map[string]*inode{}, safeNames: map[string]*inode{}}
}

// New returns an empty disk.
func New() *Disk { return &Disk{root: newDir()} }

// CutAfter cuts the power at the nth change or sync from now.
func (d *Disk) CutAfter(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cut = d.ops + n
}

// Ops counts the changes and syncs so far.
func (d *Disk) Ops() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ops
}

// step counts one change or sync. At the cut the call fails; do says whether
// its effect may still have reached the disk, which the caller cannot know.
func (d *Disk) step(do func()) error {
	if d.off {
		return ErrPowerOff
	}
	d.ops++
	if d.ops == d.cut {
		d.off = true
		if do != nil {
			do()
		}
		return ErrPowerOff
	}
	return nil
}

// Kill ends the process that uses the disk but leaves the power on: every
// later call through d fails, and the disk it returns has all that was
// written, still unsynced where it was.
func (d *Disk) Kill() *Disk {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.off = true
	return &Disk{root: d.root}
}

// Restart returns the disk as it is found when power comes back.
func (d *Disk) Restart(r *rand.Rand, loss Loss) *Disk {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.off = true
	return &Disk{root: d.root.after(r, loss, map[*inode]*inode{})}
}

func (n *inode) after(r *rand.Rand, loss Loss, done map[*inode]*inode) *inode {
	if out, ok := done[n]; ok {
		return out // two names during a half-done rename
	}
	if n.dir {
		out := newDir()
		done[n] = out
		names := map[string]*inode{}
		for k, v := range n.safeNames {
			names[k] = v
		}
		upTo := r.Intn(len(n.changes) + 1)
		for i, c := range n.changes {
			if loss == LoseAll || loss == KeepPrefix && i >= upTo || loss == KeepSectors && r.Intn(2) == 0 {
				continue
			}
			delete(names, c.remove)
			if c.add != "" {
				names[c.add] = c.node
			}
		}
		for k, v := range names {
			out.names[k] = v.after(r, loss, done)
			out.safeNames[k] = out.names[k]
		}
		return out
	}
	out := &inode{}
	done[n] = out
	data := slices.Clone(n.safe)
	upTo := r.Intn(len(n.writes) + 1)
	for i, w := range n.writes {
		switch {
		case loss == LoseAll || loss == KeepPrefix && i > upTo:
		case w.truncate:
			if loss != KeepSectors || r.Intn(2) == 0 {
				data = resize(data, w.off)
			}
		case loss == KeepAll || loss == KeepPrefix && i < upTo:
			data = put(data, w.off, w.data)
		case loss == KeepPrefix:
			data = put(data, w.off, w.data[:r.Intn(len(w.data)+1)])
		default:
			for from := int64(0); from < int64(len(w.data)); {
				to := min(((w.off+from)/sector+1)*sector-w.off, int64(len(w.data)))
				if r.Intn(2) == 0 {
					data = put(data, w.off+from, w.data[from:to])
				}
				from = to
			}
		}
	}
	out.data, out.safe = data, slices.Clone(data)
	return out
}

func resize(b []byte, n int64) []byte {
	if n <= int64(len(b)) {
		return b[:n:n]
	}
	return append(b, make([]byte, n-int64(len(b)))...)
}

func put(b []byte, off int64, p []byte) []byte {
	if len(p) == 0 {
		return b
	}
	if end := off + int64(len(p)); end > int64(len(b)) {
		b = resize(b, end)
	}
	copy(b[off:], p)
	return b
}

func split(name string) []string {
	return strings.FieldsFunc(filepath.ToSlash(filepath.Clean(name)), func(r rune) bool { return r == '/' })
}

func (d *Disk) find(name string) (*inode, error) {
	if d.off {
		return nil, ErrPowerOff
	}
	n := d.root
	for _, part := range split(name) {
		if part == "." {
			continue
		}
		if !n.dir || n.names[part] == nil {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		n = n.names[part]
	}
	return n, nil
}

func (d *Disk) parent(name string) (*inode, string, error) {
	n, err := d.find(filepath.Dir(name))
	return n, filepath.Base(name), err
}

// apply makes a change to a directory, durable only after SyncDir.
func (n *inode) apply(c change) {
	delete(n.names, c.remove)
	if c.add != "" {
		n.names[c.add] = c.node
	}
	n.changes = append(n.changes, c)
}

func (d *Disk) OpenFile(name string, flag int, _ fs.FileMode) (vfs.File, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.off {
		return nil, ErrPowerOff
	}
	dir, base, err := d.parent(name)
	if err != nil {
		return nil, err
	}
	n := dir.names[base]
	switch {
	case n == nil && flag&os.O_CREATE == 0:
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	case n != nil && flag&os.O_EXCL != 0:
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrExist}
	case n == nil:
		n = &inode{}
		do := func() { dir.apply(change{add: base, node: n}) }
		if err := d.step(do); err != nil {
			return nil, err
		}
		do()
	case flag&os.O_TRUNC != 0:
		do := func() { n.write(write{truncate: true}) }
		if err := d.step(do); err != nil {
			return nil, err
		}
		do()
	}
	return &file{d: d, n: n, append: flag&os.O_APPEND != 0}, nil
}

func (n *inode) write(w write) {
	if w.truncate {
		n.data = resize(n.data, w.off)
	} else {
		n.data = put(n.data, w.off, w.data)
	}
	n.writes = append(n.writes, w)
}

func (d *Disk) Rename(from, to string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	dir, a, err := d.parent(from)
	if err != nil {
		return err
	}
	if filepath.Dir(from) != filepath.Dir(to) {
		return errors.New("vfstest: rename across directories")
	}
	n := dir.names[a]
	if n == nil {
		return &fs.PathError{Op: "rename", Path: from, Err: fs.ErrNotExist}
	}
	do := func() { dir.apply(change{remove: a, add: filepath.Base(to), node: n}) }
	if err := d.step(do); err != nil {
		return err
	}
	do()
	return nil
}

func (d *Disk) Remove(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	dir, base, err := d.parent(name)
	if err != nil {
		return err
	}
	if dir.names[base] == nil {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}
	do := func() { dir.apply(change{remove: base}) }
	if err := d.step(do); err != nil {
		return err
	}
	do()
	return nil
}

func (d *Disk) Truncate(name string, size int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	n, err := d.find(name)
	if err != nil {
		return err
	}
	do := func() { n.write(write{off: size, truncate: true}) }
	if err := d.step(do); err != nil {
		return err
	}
	do()
	return nil
}

func (d *Disk) Mkdir(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	dir, base, err := d.parent(name)
	if err != nil {
		return err
	}
	if dir.names[base] != nil {
		return &fs.PathError{Op: "mkdir", Path: name, Err: fs.ErrExist}
	}
	do := func() { dir.apply(change{add: base, node: newDir()}) }
	if err := d.step(do); err != nil {
		return err
	}
	do()
	return nil
}

func (d *Disk) ReadDir(name string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.off {
		return nil, ErrPowerOff
	}
	n, err := d.find(name)
	if err != nil {
		return nil, err
	}
	var out []string
	for k := range n.names {
		out = append(out, k)
	}
	slices.Sort(out)
	return out, nil
}

func (d *Disk) SyncDir(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	n, err := d.find(name)
	if err != nil {
		return err
	}
	if err := d.step(nil); err != nil {
		return err
	}
	n.safeNames = map[string]*inode{}
	for k, v := range n.names {
		n.safeNames[k] = v
	}
	n.changes = nil
	return nil
}

type file struct {
	d      *Disk
	n      *inode
	pos    int64
	append bool
}

func (f *file) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	if n > 0 {
		err = nil
	}
	return n, err
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if f.d.off {
		return 0, ErrPowerOff
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *file) Write(p []byte) (int, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if f.append {
		f.pos = int64(len(f.n.data))
	}
	w := write{off: f.pos, data: slices.Clone(p)}
	do := func() { f.n.write(w) }
	if err := f.d.step(do); err != nil {
		return 0, err
	}
	do()
	f.pos += int64(len(p))
	return len(p), nil
}

func (f *file) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		f.pos = off
	case io.SeekCurrent:
		f.pos += off
	default:
		return 0, errors.New("vfstest: seek from the end")
	}
	return f.pos, nil
}

func (f *file) Sync() error {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if err := f.d.step(nil); err != nil {
		return err
	}
	f.n.safe, f.n.writes = slices.Clone(f.n.data), nil
	return nil
}

func (f *file) Size() (int64, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if f.d.off {
		return 0, ErrPowerOff
	}
	return int64(len(f.n.data)), nil
}

func (f *file) Close() error { return nil }
