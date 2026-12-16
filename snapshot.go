package snapx

import (
	"context"
	"time"
)

// Snapshot is an in-memory copy of the key-value data of a [Source], kept up
// to date in the background. Create it with [New].
//
// All methods are safe for concurrent use. Each reload replaces the data, its
// version and its load time in a single atomic step. Separate method calls,
// however, are separate reads, and a reload may happen between them.
type Snapshot[K comparable, V any] struct {
	engine[map[K]V]
}

// New creates an empty snapshot of src. The name identifies it in logs, errors
// and [ReloadInfo]. No data is loaded until [Snapshot.Start] is called.
func New[K comparable, V any](name string, src Source[K, V], opts ...Option) *Snapshot[K, V] {
	s := &Snapshot[K, V]{}
	s.init(name, src, state[map[K]V]{data: map[K]V{}}, func(m map[K]V) int { return len(m) }, opts)
	return s
}

// Start performs the initial load, blocking until it finishes, and then keeps
// the data up to date in the background until ctx is done.
//
// Once per TTL the version of the source is checked, and the data is loaded
// again only if the version has changed, up or down. If either step fails, the
// error is logged and the current data is kept.
//
// If the initial load fails, Start returns the error and may be called again.
// Otherwise, further calls return [ErrAlreadyStarted], even after ctx is done.
func (s *Snapshot[K, V]) Start(ctx context.Context) error {
	return s.start(ctx)
}

// Get returns the value stored for key and whether it was found. It never
// blocks. Before the initial load nothing is found.
func (s *Snapshot[K, V]) Get(key K) (V, bool) {
	v, ok := s.state.Load().data[key]
	return v, ok
}

// Len returns the number of items in memory. It never blocks.
func (s *Snapshot[K, V]) Len() int {
	return len(s.state.Load().data)
}

// Refresh checks the version of the source right away, instead of waiting for
// the next TTL, and loads the data again if the version has changed. It returns
// nil if the data in memory is up to date, reloaded or not.
//
// Changes made to the source before the call are always taken into account.
// Reloads never overlap: if one is in progress, Refresh waits for it to finish
// and then for one more round, shared by all the calls made in the meantime.
//
// If the source is still at a version refused by [WithMinRatio], Refresh
// returns an error wrapping [ErrSizeDrop] without loading the data again. See
// [Snapshot.ForceRefresh].
//
// The reload runs with the context given to Start. The ctx given to Refresh
// only limits the wait: if it is done first, Refresh returns its error and the
// reload goes on. Once the context given to Start is done, Refresh returns the
// error of that context.
//
// Refresh returns [ErrNotStarted] until the initial load succeeds. It must not
// be called from the [WithOnReload] hook, where it would wait for itself.
func (s *Snapshot[K, V]) Refresh(ctx context.Context) error {
	return s.request(ctx, false)
}

// ForceRefresh loads the data again right away, without checking the version
// and ignoring [WithMinRatio]. Use it to accept a legitimate drop in size, or a
// change that the version does not reflect.
//
// In all other respects it behaves like [Snapshot.Refresh]. Calls to Refresh
// and ForceRefresh that wait for the same round share a single forced load.
func (s *Snapshot[K, V]) ForceRefresh(ctx context.Context) error {
	return s.request(ctx, true)
}

// Name returns the name given to [New].
func (s *Snapshot[K, V]) Name() string {
	return s.name
}

// Version returns the version of the data in memory, or zero before the
// initial load.
func (s *Snapshot[K, V]) Version() int64 {
	return s.state.Load().version
}

// LastReload returns when the data was last loaded successfully, or the zero
// time before the initial load. It does not advance when a version check finds
// nothing new.
func (s *Snapshot[K, V]) LastReload() time.Time {
	return s.state.Load().loadedAt
}
