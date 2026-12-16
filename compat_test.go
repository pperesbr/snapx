package snapx_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/pperesbr/snapx"
)

// The declarations below use the API as it was in v0.1. They must keep
// compiling.

// DeviceSource, in example_test.go, was written for v0.1.
var (
	_ snapx.Source[string, Device]              = DeviceSource{}
	_ snapx.Source[string, Device]              = (*DeviceSource)(nil)
	_ snapx.ValueSource[map[string]Device]      = DeviceSource{}
	_ snapx.Startable                           = (*snapx.Snapshot[string, Device])(nil)
	_ interface{ Get(string) (Device, bool) }   = (*snapx.Snapshot[string, Device])(nil)
	_ func(func(snapx.ReloadInfo)) snapx.Option = snapx.WithOnReload
)

// wrappedSource embeds the interface, which makes Source a field name.
type wrappedSource struct{ snapx.Source[string, Device] }

// newSnapshot relies on inference through a type parameterized Source.
func newSnapshot[K comparable, V any](src snapx.Source[K, V]) *snapx.Snapshot[K, V] {
	return snapx.New("generic", src, snapx.WithLogger(slog.New(slog.DiscardHandler)))
}

func TestV01SourcesStillWork(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	quiet := snapx.WithLogger(slog.New(slog.DiscardHandler))
	wrapped := wrappedSource{Source: DeviceSource{}}

	for name, s := range map[string]*snapx.Snapshot[string, Device]{
		"inferred":  snapx.New("a", DeviceSource{}, quiet),
		"pointer":   snapx.New("b", &DeviceSource{}, quiet),
		"explicit":  snapx.New[string, Device]("c", DeviceSource{}, quiet),
		"embedded":  snapx.New("d", wrapped, quiet),
		"interface": snapx.New("e", wrapped.Source, quiet),
		"generic":   newSnapshot[string, Device](DeviceSource{}),
	} {
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if d, ok := s.Get("10.0.0.1"); !ok || d.Name != "olt-01" {
			t.Errorf("%s: Get = %v, %t", name, d, ok)
		}
	}
}
