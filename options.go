package snapx

import (
	"log/slog"
	"time"
)

const defaultTTL = time.Minute

type options struct {
	ttl      time.Duration
	logger   *slog.Logger
	onReload func(ReloadInfo)
	minRatio float64 // zero: not enforced
}

// Option configures a [Snapshot] or a [Value].
type Option func(*options)

// WithTTL sets the interval between version checks. The default is one minute.
// Values less than or equal to zero are ignored.
func WithTTL(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.ttl = d
		}
	}
}

// WithLogger sets the logger. The default is [slog.Default], resolved when
// [New] or [NewValue] is called. A nil logger is ignored.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithOnReload sets a hook, typically used for metrics, that is called after
// every reload attempt: the initial load, each later load, and each version
// check that fails. It is not called when the version has not changed, when the
// source is still at a version refused by [WithMinRatio], nor for background
// failures caused by the cancellation of the context.
//
// The hook runs synchronously inside the update loop (or inside
// [Snapshot.Start], for the initial load), so it must be fast and must not
// block: while it runs, no further updates happen. For anything slow, hand the
// work off to another goroutine.
//
// The hook must not call Refresh or ForceRefresh on the same snapshot, since it
// would wait for itself.
func WithOnReload(fn func(ReloadInfo)) Option {
	return func(o *options) { o.onReload = fn }
}

// WithMinRatio refuses a reload if the new size is less than r times the
// current one, to guard against an origin that is incomplete for a while. With
// 0.9, for example, a reload that loses more than 10% of the items is refused.
// It is not enforced by default, and values of r that are not greater than 0
// and at most 1 are ignored.
//
// When a reload is refused, the current data is kept, the refusal is logged and
// the [WithOnReload] hook is called with an error wrapping [ErrSizeDrop]. The
// refused version is remembered: while the source remains at that version, the
// data is not loaded again, neither by the update loop nor by Refresh, which
// returns the same error. Once the version changes, the new data is evaluated
// as usual. To accept a legitimate drop, call ForceRefresh.
//
// The size is the number of items of a [Snapshot], or the result of the Len()
// int method of the type held by a [Value]. If the type has no such method, the
// option has no effect. It does not apply to the initial load, nor when the
// current size is zero.
func WithMinRatio(r float64) Option {
	return func(o *options) {
		if r > 0 && r <= 1 {
			o.minRatio = r
		}
	}
}

// ReloadInfo describes a reload attempt. See [WithOnReload].
type ReloadInfo struct {
	// Name is the name of the [Snapshot] or [Value].
	Name string
	// Len is the number of items in memory after the attempt. For a [Value], it
	// is the result of the Len() int method of the value, or -1 if its type has
	// no such method or nothing has been loaded yet.
	Len int
	// Version is the version of the data in memory after the attempt.
	Version int64
	// Duration is how long the load, or the failed version check, took.
	Duration time.Duration
	// Err is the reason the attempt failed, or nil if it succeeded.
	Err error
}
