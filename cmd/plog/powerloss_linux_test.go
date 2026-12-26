package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
)

// shutdownVolume stops an ext4 volume at once, as a power cut would: what is
// only in the page cache or in the open journal transaction is dropped.
func shutdownVolume(dir string) error {
	const (
		ext4Shutdown = 0x8004587d // EXT4_IOC_SHUTDOWN
		noLogFlush   = 2
	)
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	flags := uint32(noLogFlush)
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), ext4Shutdown, uintptr(unsafe.Pointer(&flags))); e != 0 {
		return e
	}
	return nil
}

// TestPowerLossExt4 runs the server on a real ext4 volume and shuts the
// volume down while clients write. It needs root and a directory for the
// volume: sudo PLOG_EXT4_DIR=/tmp/plog-ext4 go test -run TestPowerLossExt4
func TestPowerLossExt4(t *testing.T) {
	work := os.Getenv("PLOG_EXT4_DIR")
	if work == "" {
		t.Skip("set PLOG_EXT4_DIR and run as root")
	}
	sh := func(name string, args ...string) {
		t.Helper()
		if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %v: %v %s", name, args, err, out)
		}
	}
	for _, policy := range []string{"always", "interval", "never"} {
		t.Run(policy, func(t *testing.T) {
			t.Parallel()
			img, mnt := filepath.Join(work, policy+".img"), filepath.Join(work, policy)
			if err := os.MkdirAll(mnt, 0o755); err != nil {
				t.Fatal(err)
			}
			sh("truncate", "-s", "256M", img)
			sh("mkfs.ext4", "-q", "-F", img)
			// Commit the journal rarely, so that little is safe by accident.
			mount := func() { sh("mount", "-o", "loop,commit=60", img, mnt) }
			mount()
			t.Cleanup(func() { exec.Command("umount", "-l", mnt).Run() })
			var mu sync.Mutex
			sent, acked := map[string]bool{}, map[string]bool{}
			late, lateLost := map[string]bool{}, 0
			lost, kept := 0, 0
			cuts := 15
			if n, err := strconv.Atoi(os.Getenv("PLOG_EXT4_CUTS")); err == nil {
				cuts = n
			}
			for cut := range cuts {
				p := startProc(t, "serve", "--dir", filepath.Join(mnt, "store"), "--fsync", policy, "--segment-bytes", "6000", "--block-rows", "40", "--wal-file-bytes", "20000", "--wal-retain", "1")
				var wg sync.WaitGroup
				var off atomic.Bool // the power is being cut
				for c := range 3 {
					wg.Go(func() {
						for b := 0; ; b++ {
							var lines []string
							for i := range 10 {
								lines = append(lines, fmt.Sprintf(`{"service":"s%d","id":"r%d-c%d-b%d-i%d","pad":%q}`, i%2, cut, c, b, i, strings.Repeat("x", (b*7+i*13)%200)))
							}
							mu.Lock()
							for _, l := range lines {
								sent[l] = true
							}
							mu.Unlock()
							resp, err := http.Post(p.url+"/ingest", "", strings.NewReader(strings.Join(lines, "\n")))
							if err != nil {
								return
							}
							var res engine.IngestResult
							err = json.NewDecoder(resp.Body).Decode(&res)
							resp.Body.Close()
							if err != nil || resp.StatusCode != 200 {
								return
							}
							// A power cut stops the server as well, so nothing is
							// acknowledged after it. Here the server lives on, and
							// an fsync that ends after the cut can report success
							// for data that is gone: TestExt4ShutdownAlone.
							to := acked
							if off.Load() {
								to = late
							}
							mu.Lock()
							for _, l := range lines {
								to[l] = true
							}
							mu.Unlock()
						}
					})
				}
				time.Sleep(time.Duration(150+cut%15*70) * time.Millisecond)
				off.Store(true)
				if err := shutdownVolume(mnt); err != nil {
					t.Fatalf("shut the volume down: %v", err)
				}
				time.Sleep(50 * time.Millisecond)
				p.kill()
				wg.Wait()
				sh("umount", mnt)
				mount()

				e, err := engine.Open(engine.Config{Dir: filepath.Join(mnt, "store"), SegmentBytes: 6000, BlockRows: 40, WALFileBytes: 20000, WALRetain: 1})
				if err != nil {
					t.Fatalf("cut %d: does not open: %v\n%s", cut, err, p.out)
				}
				res, err := e.Query("*", engine.QueryOptions{Limit: 1 << 30})
				if err != nil {
					t.Fatal(err)
				}
				e.Close()
				seen := map[string]bool{}
				for _, l := range res.Lines {
					if !sent[string(l)] || seen[string(l)] {
						t.Fatalf("cut %d: served a line nobody sent, or twice: %q", cut, l)
					}
					seen[string(l)] = true
				}
				for l := range late {
					if !seen[l] {
						lateLost++
					}
				}
				clear(late)
				gone := 0
				for l := range acked {
					if !seen[l] {
						gone++
						delete(acked, l)
					}
				}
				if gone > 0 && policy != "never" {
					t.Errorf("cut %d: %d acknowledged lines are gone\n%s", cut, gone, p.out)
				}
				lost += gone
				kept = len(res.Lines)
			}
			if len(acked) == 0 && policy != "never" {
				t.Fatal("nothing was acknowledged, so this shows nothing")
			}
			t.Logf("%d power cuts: %d lines sent, %d kept, %d acknowledged lines lost; %d lost that were acknowledged after the cut", cuts, len(sent), kept, lost, lateLost)
		})
	}
}

// TestExt4ShutdownAlone does the same to plain files, without the engine: it
// appends, fsyncs, and notes what fsync said was safe. Whatever was safe
// before the volume was shut down must be there. Of 6,000 files, 60 lacked
// data whose fsync succeeded just after, so that success means nothing.
func TestExt4ShutdownAlone(t *testing.T) {
	work := os.Getenv("PLOG_EXT4_DIR")
	if work == "" {
		t.Skip("set PLOG_EXT4_DIR and run as root")
	}
	sh := func(name string, args ...string) {
		t.Helper()
		if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %v: %v %s", name, args, err, out)
		}
	}
	img, mnt := filepath.Join(work, "alone.img"), filepath.Join(work, "alone")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	sh("truncate", "-s", "256M", img)
	sh("mkfs.ext4", "-q", "-F", img)
	const cuts, writers = 50, 6
	before, after := 0, 0
	for cut := range cuts {
		sh("mount", "-o", "loop,commit=60", img, mnt)
		var off atomic.Bool
		var wg sync.WaitGroup
		var early, late [writers]int64 // the size fsync vouched for
		name := func(w int) string { return filepath.Join(mnt, fmt.Sprintf("f%d-%d", cut, w)) }
		for w := range writers {
			f, err := os.Create(name(w))
			if err != nil {
				t.Fatal(err)
			}
			wg.Go(func() {
				defer f.Close()
				block := []byte(strings.Repeat("x", 1500))
				for size := int64(0); ; {
					if _, err := f.Write(block); err != nil {
						return
					}
					size += int64(len(block))
					if f.Sync() != nil {
						return
					}
					if off.Load() {
						late[w] = size
					} else {
						early[w] = size
					}
				}
			})
		}
		time.Sleep(time.Duration(20+cut%10*5) * time.Millisecond)
		off.Store(true)
		if err := shutdownVolume(mnt); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		sh("umount", mnt)
		sh("mount", "-o", "loop", img, mnt)
		for w := range writers {
			size := int64(0)
			if st, err := os.Stat(name(w)); err == nil {
				size = st.Size()
			}
			if size < early[w] {
				before++
			} else if size < late[w] {
				after++
			}
			os.Remove(name(w))
		}
		sh("umount", mnt)
	}
	if before > 0 {
		t.Errorf("%d files lack data that was safe before the cut", before)
	}
	t.Logf("%d cuts, %d files each: %d lost data fsynced before the cut, %d lost data whose fsync ended after it", cuts, writers, before, after)
}
