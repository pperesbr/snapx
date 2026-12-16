package snapx

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// sizeUnknown is the size of data that cannot be measured.
const sizeUnknown = -1

// engine keeps a value of type T up to date. It is shared by Value and
// Snapshot, which define the public API on top of it.
type engine[T any] struct {
	name string
	src  ValueSource[T]
	opts options
	size func(T) int // returns sizeUnknown if not measurable

	started atomic.Bool
	state   atomic.Pointer[state[T]]

	// refused is the last load refused by WithMinRatio, if it still stands.
	// Only the goroutine that runs refresh uses it.
	refused *refusal

	mu      sync.Mutex
	runCtx  context.Context // the context of Start; nil until the initial load succeeds
	pending *round          // the next round, if someone asked for it
	wake    chan struct{}   // tells the loop that pending was set
}

// state is everything that a reload replaces. It is never modified.
type state[T any] struct {
	data     T
	size     int
	version  int64
	loadedAt time.Time
}

// refusal is a load refused by WithMinRatio.
type refusal struct {
	version int64
	err     error
}

// round is one run of the update loop that callers are waiting for. The loop
// takes it from pending before reading anything from the source, so the result
// always reflects changes made before the caller asked for it.
type round struct {
	force bool
	err   error // set before done is closed
	done  chan struct{}
}

func (e *engine[T]) init(name string, src ValueSource[T], empty state[T], size func(T) int, opts []Option) {
	e.name = name
	e.src = src
	e.size = size
	e.opts = options{ttl: defaultTTL, logger: slog.Default()}
	for _, opt := range opts {
		opt(&e.opts)
	}
	e.state.Store(&empty)
	e.wake = make(chan struct{}, 1)
}

func (e *engine[T]) start(ctx context.Context) error {
	if !e.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	begin := time.Now()
	err := e.load(ctx)
	e.notify(begin, err)
	if err != nil {
		e.started.Store(false)
		return fmt.Errorf("initial load: %w", err)
	}
	e.logLoaded(ctx, "snapx: loaded")

	e.mu.Lock()
	e.runCtx = ctx
	e.mu.Unlock()
	go e.loop(ctx)
	return nil
}

// request asks the loop for a round and waits for its result. Requests made
// before the loop takes the round share it.
func (e *engine[T]) request(ctx context.Context, force bool) error {
	e.mu.Lock()
	runCtx := e.runCtx
	if runCtx == nil {
		e.mu.Unlock()
		return ErrNotStarted
	}
	if err := runCtx.Err(); err != nil {
		e.mu.Unlock()
		return err
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return err
	}
	if e.pending == nil {
		e.pending = &round{done: make(chan struct{})}
	}
	r := e.pending
	r.force = r.force || force
	e.mu.Unlock()

	select {
	case e.wake <- struct{}{}:
	default: // the loop has already been told
	}

	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	case <-runCtx.Done():
		return runCtx.Err()
	}
}

// take returns the pending round, or nil if there is none. Later requests get
// a new one.
func (e *engine[T]) take() *round {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.pending
	e.pending = nil
	return r
}

// loop is the only goroutine that loads data after the initial load, so loads
// never overlap.
func (e *engine[T]) loop(ctx context.Context) {
	t := time.NewTicker(e.opts.ttl)
	defer t.Stop()

	for {
		var r *round
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r = e.take()
		case <-e.wake:
			if r = e.take(); r == nil {
				continue // already served by a tick
			}
		}

		var err error
		if r != nil && r.force {
			err = e.reload(ctx, true)
		} else {
			err = e.refresh(ctx)
		}
		if r != nil {
			r.err = err
			close(r.done)
		}
	}
}

// refresh loads the data again if the version of the source has changed.
func (e *engine[T]) refresh(ctx context.Context) error {
	// select picks at random when the tick and ctx.Done are both ready.
	if err := ctx.Err(); err != nil {
		return err
	}

	begin := time.Now()
	v, err := e.src.Version(ctx)
	if err != nil {
		return e.fail(ctx, begin, fmt.Errorf("check version: %w", err))
	}
	if e.refused != nil && v == e.refused.version && v != e.state.Load().version {
		return e.refused.err // already reported when it was refused
	}
	e.refused = nil
	if v == e.state.Load().version {
		return nil
	}
	return e.reload(ctx, false)
}

// reload loads the data again and reports the result. If force is set, the
// minimum ratio is not enforced.
func (e *engine[T]) reload(ctx context.Context, force bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	begin := time.Now()
	minRatio := e.opts.minRatio
	if force {
		minRatio = 0
	}
	if err := e.replace(ctx, minRatio); err != nil {
		return e.fail(ctx, begin, fmt.Errorf("load: %w", err))
	}
	e.notify(begin, nil)
	e.logLoaded(ctx, "snapx: reloaded")
	return nil
}

// load replaces the data with a fresh copy, whatever its size.
func (e *engine[T]) load(ctx context.Context) error {
	return e.replace(ctx, 0)
}

// replace replaces the data with a fresh copy, or leaves it untouched on error
// or if the new size is less than minRatio times the current one.
func (e *engine[T]) replace(ctx context.Context, minRatio float64) error {
	data, v, err := e.src.Load(ctx)
	if err != nil {
		return err
	}

	size, old := e.size(data), e.state.Load().size
	// Dividing, rather than multiplying by the ratio, keeps exact cases such as
	// 7 out of 100 with a ratio of 0.07 from failing due to rounding.
	if size >= 0 && old > 0 && float64(size)/float64(old) < minRatio {
		err := fmt.Errorf("%w: from %d to %d items at version %d", ErrSizeDrop, old, size, v)
		e.refused = &refusal{version: v, err: fmt.Errorf("load: %w", err)}
		return err
	}

	e.state.Store(&state[T]{data: data, size: size, version: v, loadedAt: time.Now()})
	e.refused = nil
	return nil
}

// fail reports a background failure, unless it was caused by shutdown, and
// returns err.
func (e *engine[T]) fail(ctx context.Context, begin time.Time, err error) error {
	if ctx.Err() != nil {
		return err
	}
	e.notify(begin, err)
	e.opts.logger.ErrorContext(ctx, "snapx: reload failed, keeping current data", "snapshot", e.name, "err", err)
	return err
}

func (e *engine[T]) logLoaded(ctx context.Context, msg string) {
	st := e.state.Load()
	e.opts.logger.InfoContext(ctx, msg, "snapshot", e.name, "len", st.size, "version", st.version)
}

func (e *engine[T]) notify(begin time.Time, err error) {
	if e.opts.onReload == nil {
		return
	}
	st := e.state.Load()
	e.opts.onReload(ReloadInfo{
		Name:     e.name,
		Len:      st.size,
		Version:  st.version,
		Duration: time.Since(begin),
		Err:      err,
	})
}
