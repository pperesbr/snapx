package snapx

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
)

type startFunc func(context.Context) error

func (f startFunc) Start(ctx context.Context) error { return f(ctx) }

func TestGroupStartsInOrder(t *testing.T) {
	var order []int
	item := func(n int) Startable {
		return startFunc(func(context.Context) error { order = append(order, n); return nil })
	}
	var g Group
	g.Add(item(1), item(2))
	g.Add(item(3))
	if err := g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []int{1, 2, 3}) {
		t.Errorf("order = %v", order)
	}
}

func TestGroupStopsAtFirstError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ok, bad, never := &fakeSource{}, &fakeSource{loadErr: errBoom}, &fakeSource{}
		var g Group
		g.Add(New("ok", ok, quiet()), New("bad", bad, quiet()), New("never", never, quiet()))

		err := g.Start(t.Context())
		if !errors.Is(err, errBoom) {
			t.Fatalf("Start = %v; want errBoom", err)
		}
		if want := `snapx: start "bad": initial load: boom`; err.Error() != want {
			t.Errorf("error = %q; want %q", err, want)
		}
		wantCounts(t, ok, 1, 0)
		wantCounts(t, bad, 1, 0)
		wantCounts(t, never, 0, 0)
	})
}

func TestGroupErrorWithoutName(t *testing.T) {
	var g Group
	g.Add(startFunc(func(context.Context) error { return errBoom }))
	err := g.Start(t.Context())
	if !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "item 0 (snapx.startFunc)") {
		t.Errorf("Start = %v", err)
	}
}
