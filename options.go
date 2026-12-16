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
}

// Option configures a [Snapshot].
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
// [New] is called. A nil logger is ignored.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithOnReload sets a hook, typically used for metrics, that is called after
// every reload attempt: the initial load, each later load, and each version
// check that fails. It is not called when the version has not changed, nor for
// background failures caused by the cancellation of the context.
//
// The hook runs synchronously inside the update loop (or inside
// [Snapshot.Start], for the initial load), so it must be fast and must not
// block: while it runs, no further updates happen. For anything slow, hand the
// work off to another goroutine.
func WithOnReload(fn func(ReloadInfo)) Option {
	return func(o *options) { o.onReload = fn }
}

// ReloadInfo describes a reload attempt. See [WithOnReload].
type ReloadInfo struct {
	// Name is the name of the snapshot.
	Name string
	// Len is the number of items in memory after the attempt.
	Len int
	// Version is the version of the data in memory after the attempt.
	Version int64
	// Duration is how long the load, or the failed version check, took.
	Duration time.Duration
	// Err is the reason the attempt failed, or nil if it succeeded.
	Err error
}
