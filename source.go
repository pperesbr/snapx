package snapx

import "context"

// ValueSource loads a value of type T from some origin.
//
// The version is any int64 that changes when the data changes, such as
// max(updated_at) as a Unix timestamp. It does not have to grow: it may also go
// down, for example when the origin is restored from a backup. Changes that
// leave it the same go unnoticed. In particular, max(updated_at) only detects
// the deletion of the most recent row: to detect the others, use soft deletes
// or another version that also changes on deletion. Changes made within the
// version's resolution (one second, for Unix seconds) can also be missed, so
// prefer a finer resolution when available.
//
// No timeout is imposed on these calls, and a call that hangs stalls the
// update loop. Implementations should set their own timeouts and honor ctx.
type ValueSource[T any] interface {
	// Load returns all the data and its version.
	//
	// The version must be read before the data, or in the same query.
	// Otherwise a change made between the two reads may be missed.
	//
	// The returned value belongs to the [Snapshot] or [Value] from then on, and
	// is shared with all of its readers, so it must be treated as immutable.
	// The source must not keep a reference to it nor modify it after Load
	// returns, so each call must build a new map, slice or pointed-to value.
	Load(ctx context.Context) (T, int64, error)

	// Version returns only the current version of the data. It is called at
	// least once per TTL and should be cheap.
	Version(ctx context.Context) (int64, error)
}

// Source loads key-value data for a [Snapshot]. It is a [ValueSource] whose
// value is a map, that is, a type with these methods:
//
//	Load(ctx context.Context) (map[K]V, int64, error)
//	Version(ctx context.Context) (int64, error)
type Source[K comparable, V any] = ValueSource[map[K]V]
