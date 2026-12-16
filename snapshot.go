package snapx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
)

// ErrAlreadyStarted is returned by [Snapshot.Start] when the snapshot is
// already started or starting.
var ErrAlreadyStarted = errors.New("snapx: snapshot already started")

// Snapshot is an in-memory copy of the data of a [Source], kept up to date in
// the background. Create it with [New].
//
// All methods are safe for concurrent use.
type Snapshot[K comparable, V any] struct {
	name string
	src  Source[K, V]
	opts options

	started    atomic.Bool
	data       atomic.Pointer[map[K]V]
	version    atomic.Int64
	lastReload atomic.Pointer[time.Time]
}

// New creates an empty snapshot of src. The name identifies it in logs, errors
// and [ReloadInfo]. No data is loaded until [Snapshot.Start] is called.
func New[K comparable, V any](name string, src Source[K, V], opts ...Option) *Snapshot[K, V] {
	s := &Snapshot[K, V]{
		name: name,
		src:  src,
		opts: options{ttl: defaultTTL, logger: slog.Default()},
	}
	for _, opt := range opts {
		opt(&s.opts)
	}
	s.data.Store(&map[K]V{})
	s.lastReload.Store(&time.Time{})
	return s
}

// Start performs the initial load, blocking until it finishes, and then keeps
// the data up to date in the background until ctx is done.
//
// Once per TTL the version of the source is checked, and the data is loaded
// again only if the version has changed, up or down. If either step fails, the error is
// logged and the current data is kept.
//
// If the initial load fails, Start returns the error and may be called again.
// Otherwise, further calls return [ErrAlreadyStarted], even after ctx is done.
func (s *Snapshot[K, V]) Start(ctx context.Context) error {
	if !s.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	begin := time.Now()
	err := s.load(ctx)
	s.notify(begin, err)
	if err != nil {
		s.started.Store(false)
		return fmt.Errorf("initial load: %w", err)
	}
	s.opts.logger.InfoContext(ctx, "snapx: loaded", "snapshot", s.name, "len", s.Len(), "version", s.Version())

	go s.loop(ctx)
	return nil
}

// Get returns the value stored for key and whether it was found. It never
// blocks. Before the initial load nothing is found.
func (s *Snapshot[K, V]) Get(key K) (V, bool) {
	v, ok := (*s.data.Load())[key]
	return v, ok
}

// Len returns the number of items in memory. It never blocks.
func (s *Snapshot[K, V]) Len() int {
	return len(*s.data.Load())
}

// Name returns the name given to [New].
func (s *Snapshot[K, V]) Name() string {
	return s.name
}

// Version returns the version of the data in memory, or zero before the
// initial load.
func (s *Snapshot[K, V]) Version() int64 {
	return s.version.Load()
}

// LastReload returns when the data was last loaded successfully, or the zero
// time before the initial load. It does not advance when a version check finds
// nothing new.
func (s *Snapshot[K, V]) LastReload() time.Time {
	return *s.lastReload.Load()
}

func (s *Snapshot[K, V]) loop(ctx context.Context) {
	t := time.NewTicker(s.opts.ttl)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.refresh(ctx)
		}
	}
}

// refresh loads the data again if the version of the source has changed.
func (s *Snapshot[K, V]) refresh(ctx context.Context) {
	// select picks at random when the tick and ctx.Done are both ready.
	if ctx.Err() != nil {
		return
	}

	begin := time.Now()
	v, err := s.src.Version(ctx)
	if err != nil {
		s.fail(ctx, begin, fmt.Errorf("check version: %w", err))
		return
	}
	if v == s.version.Load() {
		return
	}

	begin = time.Now()
	if err := s.load(ctx); err != nil {
		s.fail(ctx, begin, fmt.Errorf("load: %w", err))
		return
	}
	s.notify(begin, nil)
	s.opts.logger.InfoContext(ctx, "snapx: reloaded", "snapshot", s.name, "len", s.Len(), "version", s.Version())
}

// load replaces the data with a fresh copy, or leaves it untouched on error.
func (s *Snapshot[K, V]) load(ctx context.Context) error {
	m, v, err := s.src.Load(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	s.data.Store(&m)
	s.version.Store(v)
	s.lastReload.Store(&now)
	return nil
}

// fail reports a background failure, unless it was caused by shutdown.
func (s *Snapshot[K, V]) fail(ctx context.Context, begin time.Time, err error) {
	if ctx.Err() != nil {
		return
	}
	s.notify(begin, err)
	s.opts.logger.ErrorContext(ctx, "snapx: reload failed, keeping current data", "snapshot", s.name, "err", err)
}

func (s *Snapshot[K, V]) notify(begin time.Time, err error) {
	if s.opts.onReload == nil {
		return
	}
	s.opts.onReload(ReloadInfo{
		Name:     s.name,
		Len:      s.Len(),
		Version:  s.Version(),
		Duration: time.Since(begin),
		Err:      err,
	})
}
