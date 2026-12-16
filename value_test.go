package snapx

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// topology combines several data sets that must change together.
type topology struct {
	sites   map[string]string
	devices map[string]string // device to site
}

func (t *topology) Len() int { return len(t.sites) + len(t.devices) }

func newTopology(site string) *topology {
	return &topology{
		sites:   map[string]string{"s1": site},
		devices: map[string]string{"d1": "s1", "d2": "s1"},
	}
}

func TestValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hook []ReloadInfo
		src := &slowSource[*topology]{data: newTopology("london"), version: 1}
		v := NewValue("topology", src, quiet(), WithMinRatio(0.9), WithOnReload(func(i ReloadInfo) { hook = append(hook, i) }))

		if v.Load() != nil || v.Version() != 0 || !v.LastReload().IsZero() || v.Name() != "topology" {
			t.Error("unexpected state before Start")
		}
		if err := v.Refresh(t.Context()); !errors.Is(err, ErrNotStarted) {
			t.Errorf("Refresh = %v; want ErrNotStarted", err)
		}

		mustStart(t, v)
		first := v.LastReload()
		if got := v.Load().sites["s1"]; got != "london" || v.Version() != 1 || first.IsZero() {
			t.Errorf("site, Version, LastReload = %q, %d, %v", got, v.Version(), first)
		}
		if err := v.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
			t.Errorf("second Start = %v; want ErrAlreadyStarted", err)
		}

		// Reload by the ticker, only when the version changes.
		tick(time.Minute)
		src.wantCounts(t, 1, 1)
		src.put(newTopology("paris"), 2)
		tick(time.Minute)
		src.wantCounts(t, 2, 2)
		if got := v.Load().sites["s1"]; got != "paris" || v.Version() != 2 {
			t.Errorf("site, Version = %q, %d; want paris, 2", got, v.Version())
		}
		if got := v.LastReload().Sub(first); got != 2*time.Minute {
			t.Errorf("LastReload advanced %v; want 2m", got)
		}

		// The size comes from the Len method.
		src.put(&topology{}, 3)
		if err := v.Refresh(t.Context()); !errors.Is(err, ErrSizeDrop) {
			t.Errorf("Refresh = %v; want ErrSizeDrop", err)
		}
		if err := v.ForceRefresh(t.Context()); err != nil {
			t.Error(err)
		}
		var lens []int
		for _, i := range hook {
			lens = append(lens, i.Len)
		}
		if len(lens) != 4 || lens[0] != 3 || lens[1] != 3 || lens[2] != 3 || lens[3] != 0 {
			t.Errorf("ReloadInfo.Len = %v; want [3 3 3 0]", lens)
		}
	})
}

func TestValueFailedInitialLoad(t *testing.T) {
	var got ReloadInfo
	src := &slowSource[*topology]{err: errBoom}
	v := NewValue("topology", src, quiet(), WithOnReload(func(i ReloadInfo) { got = i }))
	if err := v.Start(t.Context()); !errors.Is(err, errBoom) {
		t.Fatalf("Start = %v; want errBoom", err)
	}
	if v.Load() != nil || got.Len != -1 {
		t.Errorf("Load, ReloadInfo.Len = %v, %d; want nil, -1", v.Load(), got.Len)
	}
}

func TestValueOfUnknownSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got ReloadInfo
		// A plain map has no Len method, so WithMinRatio has no effect.
		src := &slowSource[map[int]int]{data: items(10), version: 1}
		v := NewValue("plain", src, quiet(), WithMinRatio(0.9), WithOnReload(func(i ReloadInfo) { got = i }))
		mustStart(t, v)
		src.put(items(1), 2)
		if err := v.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(v.Load()) != 1 || got.Len != -1 {
			t.Errorf("len, ReloadInfo.Len = %d, %d; want 1, -1", len(v.Load()), got.Len)
		}
	})
}
