package snapx

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

var errBoom = errors.New("boom")

// fakeSource is a Source whose contents and failures are set by the test.
type fakeSource struct {
	mu         sync.Mutex
	data       map[string]int
	version    int64
	loadErr    error
	versionErr error
	delay      time.Duration // how long Load takes
	loads      int
	checks     int
}

func (f *fakeSource) Load(context.Context) (map[string]int, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	time.Sleep(f.delay) // fake clock: only used inside synctest
	if f.loadErr != nil {
		return nil, 0, f.loadErr
	}
	return maps.Clone(f.data), f.version, nil
}

func (f *fakeSource) Version(context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checks++
	return f.version, f.versionErr
}

func (f *fakeSource) set(fn func(*fakeSource)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeSource) counts() (loads, checks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads, f.checks
}

func quiet() Option { return WithLogger(slog.New(slog.DiscardHandler)) }

func wantGet(t *testing.T, s *Snapshot[string, int], key string, want int, wantOK bool) {
	t.Helper()
	if v, ok := s.Get(key); v != want || ok != wantOK {
		t.Errorf("Get(%q) = %d, %t; want %d, %t", key, v, ok, want, wantOK)
	}
}

func wantCounts(t *testing.T, f *fakeSource, loads, checks int) {
	t.Helper()
	if l, c := f.counts(); l != loads || c != checks {
		t.Errorf("loads, checks = %d, %d; want %d, %d", l, c, loads, checks)
	}
}

// tick advances the fake clock by d and waits for the loop to settle.
func tick(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func TestBeforeStart(t *testing.T) {
	src := &fakeSource{data: map[string]int{"a": 1}, version: 1}
	s := New("test", src, quiet())

	wantGet(t, s, "a", 0, false)
	if s.Len() != 0 || s.Version() != 0 || !s.LastReload().IsZero() {
		t.Errorf("Len, Version, LastReload = %d, %d, %v; want zeros", s.Len(), s.Version(), s.LastReload())
	}
	if s.Name() != "test" {
		t.Errorf("Name = %q", s.Name())
	}
	wantCounts(t, src, 0, 0)
}

func TestInitialLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{data: map[string]int{"a": 1, "b": 2}, version: 7, delay: time.Second}
		s := New("test", src, quiet())
		begin := time.Now()
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantGet(t, s, "a", 1, true)
		wantGet(t, s, "x", 0, false)
		if s.Len() != 2 || s.Version() != 7 {
			t.Errorf("Len, Version = %d, %d; want 2, 7", s.Len(), s.Version())
		}
		if got := s.LastReload().Sub(begin); got != time.Second {
			t.Errorf("LastReload is %v after Start; want 1s", got)
		}
	})
}

func TestInitialLoadErrorAllowsRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{data: map[string]int{"a": 1}, version: 1, loadErr: errBoom}
		s := New("test", src, quiet(), WithTTL(time.Second))
		if err := s.Start(t.Context()); !errors.Is(err, errBoom) {
			t.Fatalf("Start = %v; want errBoom", err)
		}
		wantGet(t, s, "a", 0, false)
		tick(5 * time.Second)
		wantCounts(t, src, 1, 0) // no loop left behind

		src.set(func(f *fakeSource) { f.loadErr = nil })
		if err := s.Start(t.Context()); err != nil {
			t.Fatalf("retry: %v", err)
		}
		wantGet(t, s, "a", 1, true)
	})
}

func TestReloadOnlyWhenVersionChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{data: map[string]int{"a": 1, "old": 1}, version: 5}
		s := New("test", src, quiet()) // default TTL: one minute
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		first := s.LastReload()

		tick(time.Minute - 1)
		wantCounts(t, src, 1, 0)
		tick(1)
		wantCounts(t, src, 1, 1) // same version

		src.set(func(f *fakeSource) { f.data = map[string]int{"a": 2} })
		tick(time.Minute)
		wantCounts(t, src, 1, 2) // new data, but still the same version
		wantGet(t, s, "a", 1, true)
		if !s.LastReload().Equal(first) {
			t.Error("LastReload advanced without a reload")
		}

		src.set(func(f *fakeSource) { f.version = 6 })
		tick(time.Minute)
		wantCounts(t, src, 2, 3)
		wantGet(t, s, "a", 2, true)
		wantGet(t, s, "old", 0, false)
		if s.Version() != 6 {
			t.Errorf("Version = %d; want 6", s.Version())
		}
		if got := s.LastReload().Sub(first); got != 3*time.Minute {
			t.Errorf("LastReload advanced %v; want 3m", got)
		}
	})
}

func TestReloadWhenVersionDecreases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{data: map[string]int{"a": 1, "newest": 1}, version: 5}
		s := New("test", src, quiet(), WithTTL(time.Second))
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The most recent row is deleted, so max(updated_at) goes down.
		src.set(func(f *fakeSource) { f.data, f.version = map[string]int{"a": 1}, 3 })
		tick(time.Second)
		wantCounts(t, src, 2, 1)
		wantGet(t, s, "a", 1, true)
		wantGet(t, s, "newest", 0, false)
		if s.Version() != 3 {
			t.Errorf("Version = %d; want 3", s.Version())
		}

		tick(time.Second)
		wantCounts(t, src, 2, 2) // settled on the lower version
	})
}

func TestKeepsDataOnError(t *testing.T) {
	tests := map[string]func(*fakeSource){
		"version": func(f *fakeSource) { f.versionErr = errBoom },
		"load":    func(f *fakeSource) { f.loadErr = errBoom },
	}
	for name, breakIt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				src := &fakeSource{data: map[string]int{"a": 1}, version: 1}
				s := New("test", src, WithTTL(time.Second), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
				if err := s.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				first := s.LastReload()

				src.set(func(f *fakeSource) {
					f.data, f.version = map[string]int{"a": 2}, 2
					breakIt(f)
				})
				tick(time.Second)
				wantGet(t, s, "a", 1, true)
				if s.Version() != 1 || !s.LastReload().Equal(first) {
					t.Errorf("Version, LastReload = %d, %v; want unchanged", s.Version(), s.LastReload())
				}
				if !strings.Contains(logs.String(), "boom") {
					t.Errorf("error not logged: %q", logs.String())
				}

				src.set(func(f *fakeSource) { f.loadErr, f.versionErr = nil, nil })
				tick(time.Second)
				wantGet(t, s, "a", 2, true)
			})
		})
	}
}

func TestAlreadyStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{delay: time.Second}
		s := New("test", src, quiet())

		first := make(chan error, 1)
		go func() { first <- s.Start(t.Context()) }()
		synctest.Wait() // the first Start is now blocked in Load
		if err := s.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
			t.Errorf("Start while starting = %v; want ErrAlreadyStarted", err)
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if err := s.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
			t.Errorf("second Start = %v; want ErrAlreadyStarted", err)
		}
		wantCounts(t, src, 1, 0)
	})
}

func TestLoopEndsWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{version: 1}
		s := New("test", src, quiet(), WithTTL(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		tick(time.Second)
		wantCounts(t, src, 1, 1)
		cancel()
		tick(10 * time.Second)
		wantCounts(t, src, 1, 1)
	})
}

// hangingSource blocks in Version until the context is done.
type hangingSource struct{ fakeSource }

func (h *hangingSource) Version(ctx context.Context) (int64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestCancellationIsNotReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		calls := 0
		s := New("test", &hangingSource{}, WithTTL(time.Second),
			WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
			WithOnReload(func(ReloadInfo) { calls++ }))
		ctx, cancel := context.WithCancel(t.Context())
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		tick(time.Second)
		cancel()
		synctest.Wait()
		if calls != 1 {
			t.Errorf("hook called %d times; want 1", calls)
		}
		if strings.Contains(logs.String(), "ERROR") {
			t.Errorf("cancellation logged as error: %s", logs.String())
		}
	})
}

func TestOnReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []ReloadInfo
		src := &fakeSource{data: map[string]int{"a": 1}, version: 1, delay: 100 * time.Millisecond, loadErr: errBoom}
		s := New("test", src, quiet(), WithTTL(time.Second), WithOnReload(func(i ReloadInfo) { got = append(got, i) }))

		check := func(step string, n int, want ReloadInfo) {
			t.Helper()
			if len(got) != n {
				t.Fatalf("%s: hook called %d times; want %d", step, len(got), n)
			}
			last := got[n-1]
			if !errors.Is(last.Err, want.Err) {
				t.Errorf("%s: Err = %v; want %v", step, last.Err, want.Err)
			}
			last.Err, want.Err = nil, nil
			if last != want {
				t.Errorf("%s: info = %+v; want %+v", step, last, want)
			}
		}
		const took = 100 * time.Millisecond

		_ = s.Start(t.Context())
		check("failed initial load", 1, ReloadInfo{"test", 0, 0, took, errBoom})

		src.set(func(f *fakeSource) { f.loadErr = nil })
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		check("initial load", 2, ReloadInfo{"test", 1, 1, took, nil})

		tick(time.Second)
		check("unchanged", 2, ReloadInfo{"test", 1, 1, took, nil})

		src.set(func(f *fakeSource) { f.versionErr = errBoom })
		tick(time.Second)
		check("version error", 3, ReloadInfo{"test", 1, 1, 0, errBoom})

		src.set(func(f *fakeSource) {
			f.versionErr, f.loadErr = nil, errBoom
			f.data, f.version = map[string]int{"a": 1, "b": 2}, 2
		})
		tick(time.Second + took)
		check("load error", 4, ReloadInfo{"test", 1, 1, took, errBoom})

		src.set(func(f *fakeSource) { f.loadErr = nil })
		tick(time.Second)
		check("reload", 5, ReloadInfo{"test", 2, 2, took, nil})
	})
}

func TestInvalidOptionsKeepDefaults(t *testing.T) {
	s := New("test", &fakeSource{}, WithTTL(0), WithTTL(-1), WithLogger(nil), WithOnReload(nil))
	if s.opts.ttl != defaultTTL || s.opts.logger == nil {
		t.Errorf("options = %+v; want defaults", s.opts)
	}
}

// uniformSource returns maps whose values all equal the version, so that a reader
// can tell whether a map is consistent.
type uniformSource struct{ v int64 }

func (e *uniformSource) Version(context.Context) (int64, error) { return e.v + 1, nil }

func (e *uniformSource) Load(context.Context) (map[int]int64, int64, error) {
	e.v++
	m := make(map[int]int64)
	for i := range 50 {
		m[i] = e.v
	}
	return m, e.v, nil
}

// TestConcurrentReads exists mostly for the race detector.
func TestConcurrentReads(t *testing.T) {
	s := New("test", &uniformSource{}, quiet())
	if err := s.load(t.Context()); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			var last int64
			for {
				select {
				case <-done:
					return
				default:
				}
				v, ok := s.Get(1)
				if !ok || v < last || s.Len() != 50 {
					t.Errorf("Get = %d, %t after %d; Len = %d", v, ok, last, s.Len())
					return
				}
				last = v
				_, _ = s.Version(), s.LastReload()
			}
		})
	}
	for range 1000 {
		s.refresh(t.Context())
	}
	close(done)
	wg.Wait()
	if s.Version() != 1001 {
		t.Errorf("Version = %d; want 1001", s.Version())
	}
}
