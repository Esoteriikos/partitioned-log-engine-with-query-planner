package engine

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs/vfstest"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// TestPowerLoss cuts the power at every change to the disk in turn, brings
// the store back from what the disk may hold, and does it again from there,
// three times over. Whatever the fsync policy:
//
//   - the store opens again without help,
//   - it serves a prefix of the lines sent, each whole and once,
//   - nothing it served after the last restart is gone,
//   - it is still the same store to a replica.
//
// Under always and interval, no acknowledged line is gone.
func TestPowerLoss(t *testing.T) {
	for _, policy := range []wal.Policy{wal.SyncAlways, wal.SyncInterval, wal.SyncNever} {
		for loss := vfstest.Loss(0); loss < vfstest.Losses; loss++ {
			t.Run(fmt.Sprintf("%s/%s", policy, loss), func(t *testing.T) {
				t.Parallel()
				full := &powerRun{t: t, policy: policy, disk: vfstest.New(), r: rand.New(rand.NewSource(1))}
				full.life(0)
				total := full.disk.Ops()
				cuts, failed := 0, 0
				for cut := 1; cut <= total && failed < 3; cut += cutStep {
					run := &powerRun{t: t, policy: policy, disk: vfstest.New(), r: rand.New(rand.NewSource(int64(cut)))}
					for life := 0; life < 3; life++ {
						at := cut
						if life > 0 {
							at = 1 + run.r.Intn(total)
						}
						run.life(at)
						// Half of the time only the process dies at first. What
						// it comes back with is served, so it has to last.
						var err error
						if run.r.Intn(2) == 0 {
							run.disk = run.disk.Kill()
							if err = run.check(); err != nil {
								err = fmt.Errorf("after the process died: %w", err)
							}
						}
						if err == nil {
							run.disk = run.disk.Restart(run.r, loss)
							cuts++
							err = run.check()
						}
						if err != nil {
							t.Errorf("cut at change %d, life %d: %v", at, life, err)
							failed++
							break
						}
					}
				}
				t.Logf("%d power cuts", cuts)
			})
		}
	}
}

// powerRun is one store through several power cuts.
type powerRun struct {
	t      *testing.T
	policy wal.Policy
	disk   *vfstest.Disk
	r      *rand.Rand
	id     string   // the store's ID once it has opened
	sent   []string // every line that may be in the store, in order
	keep   int      // how many of them must be
	next   int
}

func (p *powerRun) config() Config {
	return Config{Dir: ".", FS: p.disk, FsyncPolicy: p.policy, FsyncInterval: 100 * time.Microsecond,
		SegmentBytes: 700, ActiveBytes: 1500, BlockRows: 4, WALFileBytes: 600, WALRetain: 1}
}

func (p *powerRun) line() string {
	p.next++
	return fmt.Sprintf(`{"service":"%c","ts":%d,"n":%d,"pad":"%0*d"}`, 'a'+rune(p.next%3), 1798192800000+int64(p.next%2)*3600000, p.next, 20+p.r.Intn(60), p.next)
}

// life opens the store and writes to it until the power is cut at the given
// change, or 40 batches are in.
func (p *powerRun) life(cut int) {
	if cut > 0 {
		p.disk.CutAfter(cut)
	}
	e, err := Open(p.config())
	if err != nil {
		if cut == 0 {
			p.t.Fatal(err)
		}
		return
	}
	defer e.Close()
	if p.id == "" {
		p.id = e.StoreID()
	}
	for b := 0; b < 40; b++ {
		var batch [][]byte
		for range 1 + p.r.Intn(4) {
			l := p.line()
			batch = append(batch, []byte(l))
			p.sent = append(p.sent, l)
		}
		if _, err := e.Ingest(batch); err != nil {
			return
		}
		if p.policy != wal.SyncNever {
			p.keep = len(p.sent)
		}
		if b%15 == 14 {
			if _, err := e.Seal(); err != nil {
				return
			}
		}
	}
}

// check opens the store after a cut and compares it with what was sent. It
// then ends as a killed process does, without closing anything.
func (p *powerRun) check() error {
	e, err := Open(p.config())
	if err != nil {
		return fmt.Errorf("does not open: %w", err)
	}
	defer func() {
		p.disk = p.disk.Kill()
		e.Close()
	}()
	if p.id != "" && e.StoreID() != p.id {
		return fmt.Errorf("came back as another store")
	}
	p.id = e.StoreID()
	res, err := e.Query("*", QueryOptions{Limit: 1 << 30})
	if err != nil {
		return err
	}
	got := map[string]int{}
	for _, l := range res.Lines {
		got[string(l)]++
	}
	if len(got) != len(res.Lines) {
		return fmt.Errorf("%d lines served, %d different", len(res.Lines), len(got))
	}
	if len(got) < p.keep {
		return fmt.Errorf("%d lines served, %d must be there", len(got), p.keep)
	}
	if len(got) > len(p.sent) {
		return fmt.Errorf("%d lines served, %d sent", len(got), len(p.sent))
	}
	for i, l := range p.sent[:len(got)] {
		if got[l] != 1 {
			return fmt.Errorf("line %d of %d is missing while later ones are there", i+1, len(got))
		}
	}
	if last := e.AppliedSeq(); last != uint64(len(got)) {
		return fmt.Errorf("the last sequence is %d for %d lines", last, len(got))
	}
	p.sent = p.sent[:len(got)]
	p.keep = len(got)
	return nil
}

// TestPowerLossWithWriters does the same with several writers at once, who
// share fsyncs and seals.
func TestPowerLossWithWriters(t *testing.T) {
	for _, policy := range []wal.Policy{wal.SyncAlways, wal.SyncInterval} {
		for loss := vfstest.Loss(0); loss < vfstest.Losses; loss++ {
			t.Run(fmt.Sprintf("%s/%s", policy, loss), func(t *testing.T) {
				t.Parallel()
				for seed := int64(1); seed <= 60; seed++ {
					r := rand.New(rand.NewSource(seed))
					p := &powerRun{policy: policy, disk: vfstest.New(), r: r}
					p.disk.CutAfter(1 + r.Intn(400))
					var mu sync.Mutex
					sent, acked := map[string]bool{}, map[string]bool{}
					if e, err := Open(p.config()); err == nil {
						var wg sync.WaitGroup
						for w := range 4 {
							wg.Go(func() {
								for i := 0; i < 60; i++ {
									l := fmt.Sprintf(`{"service":"%c","ts":1798192800000,"w":%d,"n":%d}`, 'a'+rune(i%3), w, i)
									mu.Lock()
									sent[l] = true
									mu.Unlock()
									if _, err := e.Ingest([][]byte{[]byte(l)}); err != nil {
										return
									}
									mu.Lock()
									acked[l] = true
									mu.Unlock()
								}
							})
						}
						wg.Wait()
						e.Close()
					}
					p.disk = p.disk.Restart(r, loss)
					e, err := Open(p.config())
					if err != nil {
						t.Fatalf("seed %d: does not open: %v", seed, err)
					}
					res, err := e.Query("*", QueryOptions{Limit: 1 << 30})
					if err != nil {
						t.Fatal(err)
					}
					for _, l := range res.Lines {
						if !sent[string(l)] {
							t.Fatalf("seed %d: served %q, which was not sent or came twice", seed, l)
						}
						delete(sent, string(l))
						delete(acked, string(l))
					}
					if len(acked) > 0 {
						t.Fatalf("seed %d: %d acknowledged lines are gone", seed, len(acked))
					}
					e.Close()
				}
			})
		}
	}
}
