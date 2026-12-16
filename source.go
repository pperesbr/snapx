package snapx

import "context"

// Source loads reference data from some origin.
//
// The version is any int64 that changes when the data changes, such as
// max(updated_at) as a Unix timestamp. It does not have to grow: it may also go
// down, for example when the origin is restored from a backup. Changes that
// leave it the same go unnoticed. In particular, max(updated_at) only detects
// the deletion of the most recent row: to detect the others, use soft deletes
// or another version that also changes on deletion. Changes made
// within the version's resolution (one second, for Unix seconds) can also be
// missed, so prefer a finer resolution when available.
//
// Snapshot imposes no timeout on these calls, and a call that hangs stalls the
// reload loop. Implementations should set their own timeouts and honor ctx.
type Source[K comparable, V any] interface {
	// Load returns all the data and its version.
	//
	// The version must be read before the data, or in the same query.
	// Otherwise a change made between the two reads may be missed.
	//
	// The returned map belongs to the snapshot from then on. The source must
	// not keep a reference to it nor modify it after Load returns, so each
	// call must build a new map.
	Load(ctx context.Context) (map[K]V, int64, error)

	// Version returns only the current version of the data. It is called once
	// per TTL and should be cheap.
	Version(ctx context.Context) (int64, error)
}
