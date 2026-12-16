package snapx

import (
	"context"
	"time"
)

// Value is an in-memory copy of a single value of any type, such as a struct
// that combines several data sets, kept up to date in the background. Create
// it with [NewValue]. For plain key-value data, use [Snapshot].
//
// All methods are safe for concurrent use. Each reload replaces the value, its
// version and its load time in a single atomic step. Separate method calls,
// however, are separate reads, and a reload may happen between them.
type Value[T any] struct {
	engine[T]
}

// NewValue creates a value that is loaded from src. The name identifies it in
// logs, errors and [ReloadInfo]. Nothing is loaded until [Value.Start] is
// called.
//
// If T has a Len() int method, it is called once on each loaded value, to fill
// ReloadInfo.Len and to enforce [WithMinRatio].
func NewValue[T any](name string, src ValueSource[T], opts ...Option) *Value[T] {
	v := &Value[T]{}
	v.init(name, src, state[T]{size: sizeUnknown}, sizeOf[T], opts)
	return v
}

func sizeOf[T any](data T) int {
	if l, ok := any(data).(interface{ Len() int }); ok {
		return l.Len()
	}
	return sizeUnknown
}

// Start performs the initial load, blocking until it finishes, and then keeps
// the value up to date in the background until ctx is done. It behaves exactly
// like [Snapshot.Start].
func (v *Value[T]) Start(ctx context.Context) error {
	return v.start(ctx)
}

// Load returns the current value. It never blocks. Before the initial load it
// returns the zero value of T, which is nil if T is a pointer.
//
// The value is shared with every other caller and must not be modified.
func (v *Value[T]) Load() T {
	return v.state.Load().data
}

// Refresh checks the version of the source right away, instead of waiting for
// the next TTL, and loads the value again if the version has changed. It
// behaves exactly like [Snapshot.Refresh].
func (v *Value[T]) Refresh(ctx context.Context) error {
	return v.request(ctx, false)
}

// ForceRefresh loads the value again right away, without checking the version
// and ignoring [WithMinRatio]. It behaves exactly like [Snapshot.ForceRefresh].
func (v *Value[T]) ForceRefresh(ctx context.Context) error {
	return v.request(ctx, true)
}

// Name returns the name given to [NewValue].
func (v *Value[T]) Name() string {
	return v.name
}

// Version returns the version of the value in memory, or zero before the
// initial load.
func (v *Value[T]) Version() int64 {
	return v.state.Load().version
}

// LastReload returns when the value was last loaded successfully, or the zero
// time before the initial load. It does not advance when a version check finds
// nothing new.
func (v *Value[T]) LastReload() time.Time {
	return v.state.Load().loadedAt
}
