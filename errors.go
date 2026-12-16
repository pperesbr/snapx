package snapx

import "errors"

var (
	// ErrAlreadyStarted is returned by Start when the [Snapshot] or [Value] is
	// already started or starting.
	ErrAlreadyStarted = errors.New("snapx: snapshot already started")

	// ErrNotStarted is returned by Refresh and ForceRefresh when the initial
	// load of the [Snapshot] or [Value] has not succeeded yet.
	ErrNotStarted = errors.New("snapx: snapshot not started")

	// ErrSizeDrop is the reason a reload was refused because of [WithMinRatio].
	ErrSizeDrop = errors.New("snapx: size dropped below the minimum ratio")
)
