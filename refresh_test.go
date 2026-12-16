package snapx

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// slowSource is a ValueSource whose Load reads the data at once and then takes
// a while to return it, as a query would. Unlike fakeSource, it can be changed
// during a Load.
type slowSource[T any] struct {
	mu      sync.Mutex
	data    T
	version int64
	err     error
	delay   time.Duration

	loads, checks     int
	active, maxActive int
}

func (s *slowSource[T]) Load(ctx context.Context) (T, int64, error) {
	s.mu.Lock()
	data, version, err := s.data, s.version, s.err
	s.loads++
	s.active++
	s.maxActive = max(s.maxActive, s.active)
	s.mu.Unlock()

	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		err = ctx.Err()
	}

	s.mu.Lock()
	s.active--
	s.mu.Unlock()
	return data, version, err
}

func (s *slowSource[T]) Version(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks++
	return s.version, nil
}

func (s *slowSource[T]) put(data T, version int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.version = data, version
}

func (s *slowSource[T]) wantCounts(t *testing.T, loads, checks int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loads != loads || s.checks != checks {
		t.Errorf("loads, checks = %d, %d; want %d, %d", s.loads, s.checks, loads, checks)
	}
	if s.maxActive > 1 {
		t.Errorf("%d loads ran at the same time", s.maxActive)
	}
}

func items(n int) map[int]int {
	m := make(map[int]int)
	for i := range n {
		m[i] = i
	}
	return m
}

func mustStart(t *testing.T, s Startable) {
	t.Helper()
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRefreshReloadsNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[string]int]{data: map[string]int{"a": 1}, version: 1}
		s := New("test", src, quiet())
		mustStart(t, s)
		begin := time.Now()

		if err := s.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		src.wantCounts(t, 1, 1) // same version: checked, not loaded

		src.put(map[string]int{"a": 2}, 2)
		if err := s.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		src.wantCounts(t, 2, 2)
		wantGet(t, s, "a", 2, true)
		if !time.Now().Equal(begin) {
			t.Error("Refresh waited for the ticker")
		}
	})
}

func TestRefreshReturnsSourceError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &fakeSource{data: map[string]int{"a": 1}, version: 1}
		s := New("test", src, quiet())
		mustStart(t, s)

		src.set(func(f *fakeSource) { f.versionErr = errBoom })
		if err := s.Refresh(t.Context()); !errors.Is(err, errBoom) {
			t.Errorf("Refresh = %v; want errBoom", err)
		}
		src.set(func(f *fakeSource) { f.versionErr, f.loadErr, f.version = nil, errBoom, 2 })
		if err := s.Refresh(t.Context()); !errors.Is(err, errBoom) {
			t.Errorf("Refresh = %v; want errBoom", err)
		}
		wantGet(t, s, "a", 1, true)
	})
}

func TestRefreshNotStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[string]int]{delay: time.Second, err: errBoom}
		s := New("test", src, quiet())
		want := func(step string) {
			t.Helper()
			if err := s.Refresh(t.Context()); !errors.Is(err, ErrNotStarted) {
				t.Errorf("%s: Refresh = %v; want ErrNotStarted", step, err)
			}
			if err := s.ForceRefresh(t.Context()); !errors.Is(err, ErrNotStarted) {
				t.Errorf("%s: ForceRefresh = %v; want ErrNotStarted", step, err)
			}
		}

		want("before Start")
		go s.Start(t.Context())
		synctest.Wait()
		want("during the initial load")
		tick(time.Second)
		want("after a failed Start")
		src.wantCounts(t, 1, 0)
	})
}

func TestConcurrentRefreshesLoadOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[string]int]{data: map[string]int{"a": 1}, version: 1, delay: time.Second}
		s := New("test", src, quiet(), WithTTL(time.Hour))
		mustStart(t, s)

		src.put(map[string]int{"a": 2}, 2)
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				if err := s.Refresh(t.Context()); err != nil {
					t.Error(err)
				}
				wantGet(t, s, "a", 2, true)
			})
		}
		wg.Wait()
		synctest.Wait()

		src.mu.Lock()
		loads := src.loads
		src.mu.Unlock()
		if loads != 2 { // the initial one and a single reload
			t.Errorf("loads = %d; want 2", loads)
		}
	})
}

// A Refresh that arrives during a reload must not settle for data read before
// the call: it waits for one extra round, shared by all such calls.
func TestRefreshDuringReloadRunsOnceMore(t *testing.T) {
	// The reload in progress may come from another Refresh or from the ticker.
	starters := map[string]func(*testing.T, *Snapshot[string, int]){
		"refresh": func(t *testing.T, s *Snapshot[string, int]) { go s.Refresh(t.Context()) },
		"tick":    func(*testing.T, *Snapshot[string, int]) { time.Sleep(time.Minute) },
	}
	for name, startReload := range starters {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := &slowSource[map[string]int]{data: map[string]int{"a": 1}, version: 1, delay: time.Second}
				s := New("test", src, quiet())
				mustStart(t, s)

				src.put(map[string]int{"a": 2}, 2)
				startReload(t, s)
				synctest.Wait() // Load has read version 2 and has not returned yet
				src.wantCounts(t, 2, 1)

				src.put(map[string]int{"a": 3}, 3)
				var wg sync.WaitGroup
				for range 10 {
					wg.Go(func() {
						if err := s.Refresh(t.Context()); err != nil {
							t.Error(err)
						}
						wantGet(t, s, "a", 3, true)
					})
				}
				wg.Wait()
				synctest.Wait()
				src.wantCounts(t, 3, 2) // exactly one extra round
			})
		})
	}
}

func TestRefreshWaiterCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[string]int]{data: map[string]int{"a": 1}, version: 1, delay: time.Second}
		s := New("test", src, quiet())
		mustStart(t, s)
		src.put(map[string]int{"a": 2}, 2)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second/2)
		defer cancel()
		if err := s.Refresh(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Refresh = %v; want DeadlineExceeded", err)
		}
		wantGet(t, s, "a", 1, true)
		tick(time.Second)
		wantGet(t, s, "a", 2, true) // the reload went on

		if err := s.Refresh(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Refresh with a done context = %v; want DeadlineExceeded", err)
		}
	})
}

func TestRefreshAfterShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[string]int]{version: 1, delay: time.Second}
		s := New("test", src, quiet())
		ctx, cancel := context.WithCancel(t.Context())
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}

		src.put(nil, 2)
		waiting := make(chan error, 1)
		go func() { waiting <- s.Refresh(t.Context()) }()
		synctest.Wait()
		cancel()
		if err := <-waiting; !errors.Is(err, context.Canceled) {
			t.Errorf("waiting Refresh = %v; want Canceled", err)
		}
		if err := s.Refresh(t.Context()); !errors.Is(err, context.Canceled) {
			t.Errorf("Refresh after shutdown = %v; want Canceled", err)
		}
	})
}

func TestMinRatio(t *testing.T) {
	tests := []struct {
		name     string
		ratio    float64
		old, new int
		refused  bool
	}{
		{"not set", 0, 10, 1, false},
		{"above", 0.5, 10, 6, false},
		{"exact", 0.5, 10, 5, false},
		{"exact with rounding", 0.07, 100, 7, false},
		{"below", 0.5, 10, 4, true},
		{"to empty", 0.5, 10, 0, true},
		{"growing", 1, 10, 11, false},
		{"from empty", 1, 0, 0, false},
		{"negative is ignored", -1, 10, 1, false},
		{"above 1 is ignored", 1.5, 10, 10, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := &slowSource[map[int]int]{data: items(tt.old), version: 1}
				s := New("test", src, quiet(), WithMinRatio(tt.ratio))
				mustStart(t, s)

				src.put(items(tt.new), 2)
				err := s.Refresh(t.Context())
				wantLen, wantVersion := tt.new, int64(2)
				if tt.refused {
					wantLen, wantVersion = tt.old, 1
				}
				if errors.Is(err, ErrSizeDrop) != tt.refused || (err != nil) != tt.refused {
					t.Errorf("Refresh = %v; want refused = %t", err, tt.refused)
				}
				if s.Len() != wantLen || s.Version() != wantVersion {
					t.Errorf("Len, Version = %d, %d; want %d, %d", s.Len(), s.Version(), wantLen, wantVersion)
				}
			})
		})
	}
}

func TestRefusedVersionIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hook []ReloadInfo
		src := &slowSource[map[int]int]{data: items(10), version: 1}
		s := New("test", src, quiet(), WithMinRatio(0.9), WithOnReload(func(i ReloadInfo) { hook = append(hook, i) }))
		mustStart(t, s)

		src.put(items(5), 2)
		tick(time.Minute)
		src.wantCounts(t, 2, 1)
		if len(hook) != 2 || !errors.Is(hook[1].Err, ErrSizeDrop) || hook[1].Len != 10 || hook[1].Version != 1 {
			t.Fatalf("hook = %+v; want a refusal with the current data", hook)
		}

		// Same version: no load, log or hook, whether by tick or Refresh.
		tick(3 * time.Minute)
		src.wantCounts(t, 2, 4)
		if err := s.Refresh(t.Context()); !errors.Is(err, ErrSizeDrop) {
			t.Errorf("Refresh = %v; want ErrSizeDrop", err)
		}
		src.wantCounts(t, 2, 5)
		if len(hook) != 2 {
			t.Errorf("hook called %d times; want 2", len(hook))
		}

		// Another version, still too small: evaluated and refused again.
		src.put(items(6), 3)
		tick(time.Minute)
		src.wantCounts(t, 3, 6)
		if len(hook) != 3 || s.Len() != 10 {
			t.Errorf("hook calls, Len = %d, %d; want 3, 10", len(hook), s.Len())
		}

		// Back to the current version and again to the refused one: the version
		// has changed, so it is evaluated once more.
		src.put(items(10), 1)
		if err := s.Refresh(t.Context()); err != nil {
			t.Errorf("Refresh at the current version = %v", err)
		}
		src.put(items(6), 3)
		if err := s.Refresh(t.Context()); !errors.Is(err, ErrSizeDrop) {
			t.Errorf("Refresh = %v; want ErrSizeDrop", err)
		}
		src.wantCounts(t, 4, 8)

		// Large enough: accepted.
		src.put(items(9), 4)
		tick(time.Minute)
		if s.Len() != 9 || s.Version() != 4 {
			t.Errorf("Len, Version = %d, %d; want 9, 4", s.Len(), s.Version())
		}
	})
}

func TestForceRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[int]int]{data: items(10), version: 1}
		s := New("test", src, quiet(), WithMinRatio(0.9))
		mustStart(t, s)

		src.put(items(5), 2)
		if err := s.Refresh(t.Context()); !errors.Is(err, ErrSizeDrop) {
			t.Fatalf("Refresh = %v; want ErrSizeDrop", err)
		}
		if err := s.ForceRefresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		if s.Len() != 5 || s.Version() != 2 {
			t.Errorf("Len, Version = %d, %d; want 5, 2", s.Len(), s.Version())
		}

		// The accepted size is the new reference, and the ratio still applies.
		if err := s.Refresh(t.Context()); err != nil {
			t.Errorf("Refresh after ForceRefresh = %v", err)
		}
		src.put(items(1), 3)
		if err := s.Refresh(t.Context()); !errors.Is(err, ErrSizeDrop) {
			t.Errorf("Refresh = %v; want ErrSizeDrop", err)
		}

		// It loads even if the version has not changed.
		src.put(items(4), 2)
		if err := s.ForceRefresh(t.Context()); err != nil || s.Len() != 4 {
			t.Errorf("ForceRefresh = %v, Len = %d; want nil, 4", err, s.Len())
		}
	})
}

func TestForceRefreshDuringReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &slowSource[map[int]int]{data: items(10), version: 1, delay: time.Second}
		s := New("test", src, quiet(), WithMinRatio(0.9))
		mustStart(t, s)

		src.put(items(5), 2)
		first := make(chan error, 1)
		go func() { first <- s.Refresh(t.Context()) }()
		synctest.Wait()

		// These share the extra round, which must be a forced one.
		var wg sync.WaitGroup
		for _, refresh := range []func(context.Context) error{s.Refresh, s.ForceRefresh, s.Refresh} {
			wg.Go(func() {
				if err := refresh(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if err := <-first; !errors.Is(err, ErrSizeDrop) {
			t.Errorf("first Refresh = %v; want ErrSizeDrop", err)
		}
		if s.Len() != 5 {
			t.Errorf("Len = %d; want 5", s.Len())
		}
		src.wantCounts(t, 3, 1)
	})
}

// TestStateIsConsistent checks that the data, the size and the version always
// change together.
func TestStateIsConsistent(t *testing.T) {
	s := New("test", &uniformSource{}, quiet())
	if err := s.load(t.Context()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if st := s.state.Load(); st.data[1] != st.version || st.size != len(st.data) {
					t.Errorf("data of version %d with version %d", st.data[1], st.version)
					return
				}
			}
		})
	}
	for range 1000 {
		if err := s.refresh(t.Context()); err != nil {
			t.Error(err)
		}
	}
	close(done)
	wg.Wait()
}
