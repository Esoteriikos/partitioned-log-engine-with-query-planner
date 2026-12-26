// Package replica keeps an engine in step with a primary by following its
// write-ahead log over HTTP.
package replica

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/api"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// Options configures a Follower.
type Options struct {
	Primary string        // base URL of the primary
	Poll    time.Duration // wait between polls once caught up; default 100ms
	MaxLag  uint64        // records behind and still ready; default 0
	Stale   time.Duration // not ready after this long without the primary; default 3s
	Batch   int           // records per request; default 10000, and up to maxBatch when further behind
}

// Follower copies a primary's log into a local engine.
type Follower struct {
	opts   Options
	e      *engine.Engine
	client *http.Client

	mu      sync.Mutex
	last    uint64    // the primary's last sequence at the last contact
	contact time.Time // when that was
	err     error     // why the last attempt failed
}

// maxBatch is the most the primary sends at once. Every request waits for an
// fsync here, so a replica that is far behind asks for more at a time.
const maxBatch = 100000

// ErrDiverged means following further would mix two histories. It does not
// go away by retrying: the replica needs a fresh directory or a snapshot.
var ErrDiverged = errors.New("replica: cannot follow this primary")

// New makes a follower that applies to e.
func New(e *engine.Engine, opts Options) *Follower {
	opts.Primary = strings.TrimRight(opts.Primary, "/")
	if !strings.HasPrefix(opts.Primary, "http") {
		opts.Primary = "http://" + opts.Primary
	}
	if opts.Poll <= 0 {
		opts.Poll = 100 * time.Millisecond
	}
	if opts.Stale <= 0 {
		opts.Stale = 3 * time.Second
	}
	if opts.Batch <= 0 {
		opts.Batch = 10000
	}
	return &Follower{opts: opts, e: e, client: &http.Client{Timeout: 30 * time.Second}}
}

// Run follows the primary until ctx ends. It retries when the primary is
// away and returns only ErrDiverged or the context's error.
func (f *Follower) Run(ctx context.Context) error {
	for {
		n, err := f.step(ctx)
		f.mu.Lock()
		f.err = err
		f.mu.Unlock()
		if errors.Is(err, ErrDiverged) {
			return err
		}
		wait := f.opts.Poll
		if err == nil && n > 0 {
			wait = 0 // there may be more
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// step fetches and applies one batch.
func (f *Follower) step(ctx context.Context) (int, error) {
	applied := f.e.AppliedSeq()
	batch := uint64(f.opts.Batch)
	f.mu.Lock()
	if f.last > applied {
		batch = max(batch, min(f.last-applied, maxBatch))
	}
	f.mu.Unlock()
	req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("%s/wal?from=%d&max=%d", f.opts.Primary, applied+1, batch), nil)
	if err != nil {
		return 0, err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		msg, _ := bufio.NewReader(resp.Body).ReadString('\n')
		msg = strings.TrimSpace(msg)
		if resp.StatusCode == http.StatusGone {
			return 0, fmt.Errorf("%w: %s; restore a snapshot first", ErrDiverged, msg)
		}
		return 0, fmt.Errorf("replica: primary answered %d: %s", resp.StatusCode, msg)
	}
	last, err := strconv.ParseUint(resp.Header.Get(api.HeaderLastSeq), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("replica: bad %s header: %w", api.HeaderLastSeq, err)
	}
	if err := f.e.AdoptStoreID(resp.Header.Get(api.HeaderStoreID)); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrDiverged, err)
	}
	if last < applied {
		return 0, fmt.Errorf("%w: it stops at %d and this replica is at %d", ErrDiverged, last, applied)
	}
	var recs []wal.Record
	sr := wal.NewStreamReader(resp.Body)
	for {
		rec, err := sr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err // cut off or damaged on the way: ask again
		}
		recs = append(recs, rec)
	}
	if err := f.e.Apply(recs); err != nil {
		if errors.Is(err, engine.ErrGap) {
			return 0, fmt.Errorf("%w: %v", ErrDiverged, err)
		}
		return 0, err
	}
	f.mu.Lock()
	f.last, f.contact = last, time.Now()
	f.mu.Unlock()
	return len(recs), nil
}

// Ready reports whether the replica is close enough to the primary to serve,
// and describes its state.
func (f *Follower) Ready() (bool, string) {
	applied := f.e.AppliedSeq()
	f.mu.Lock()
	defer f.mu.Unlock()
	var lag uint64
	if f.last > applied {
		lag = f.last - applied
	}
	state := fmt.Sprintf("applied %d, primary at %d, %d behind", applied, f.last, lag)
	switch {
	case f.contact.IsZero() && f.err == nil:
		return false, "waiting for the primary"
	case errors.Is(f.err, ErrDiverged):
		return false, f.err.Error()
	case time.Since(f.contact) > f.opts.Stale:
		return false, fmt.Sprintf("%s; no contact since then: %v", state, f.err)
	}
	return lag <= f.opts.MaxLag, state
}
