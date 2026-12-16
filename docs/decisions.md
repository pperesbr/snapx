# Design decisions

Why snapx works the way it does. Each entry gives the context, the decision and
the alternative that was rejected.

## v0.1

### Empty map before Start

- **Context:** consumers may call `Get` before the initial load, for example due
  to a wrong startup order.
- **Decision:** a `Snapshot` starts with an empty map, so `Get` reports "not
  found" and `Len` returns 0.
- **Rejected:** starting with a nil pointer, which would panic on `Get` or require
  a check in every read.

### Reload when the version changes, not only when it grows

- **Context:** the first implementation reloaded only if the new version was
  greater. With `max(updated_at)`, the version goes down when the most recent row
  is deleted or the origin is restored from a backup, and the data would stay
  outdated.
- **Decision:** reload whenever the version is different from the one in memory.
- **Rejected:** requiring versions that only grow. The cost of the decision is
  that replicas with different delays can make the version oscillate and cause
  extra reloads, which is documented as a caveat.

### The map returned by a Source belongs to the snapshot

- **Context:** readers use the map without locks. If the source kept changing it,
  there would be a data race.
- **Decision:** the map belongs to the snapshot once `Load` returns. The source
  must build a new one on every call and keep no reference to it.
- **Rejected:** a defensive copy on every reload, which would cost time and memory
  on every load to protect against a mistake that is easy to avoid.

### Synchronous hook

- **Context:** `WithOnReload` exists mostly for metrics, which are fast.
- **Decision:** the hook runs inside the update loop. Calls are ordered and never
  overlap. It must be fast, and must not call `Refresh` or `ForceRefresh` on the
  same snapshot, since it would wait for itself.
- **Rejected:** one goroutine per call, which would lose the ordering and allow
  calls to pile up. A caller that needs something slow can start its own
  goroutine.

## v0.2

### All state behind a single pointer

- **Context:** in v0.1 the data, the version and the load time were separate
  atomics, so new data could be seen with the old version.
- **Decision:** keep them in one immutable struct, replaced in a single atomic
  store.
- **Rejected:** a mutex around the fields, which would make reads lock. Separate
  calls, such as `Get` and then `Version`, are still separate reads. This is
  documented rather than solved with another method.

### Value[T] as the general form, with Snapshot on the same base

- **Context:** some data is not a single map, such as several maps that must
  change together.
- **Decision:** add `Value[T]` for any type. `Snapshot[K, V]` keeps its API and
  works as the map version of it. Internally, both are thin layers over an
  unexported `engine[T]`.
- **Rejected:** a `Snapshot` that literally contains a `Value`. Embedding it would
  expose `Value.Load` in the API of `Snapshot`, and the existing tests, which
  reach into unexported fields, would have to change.

### Source as a generic alias

- **Context:** `ValueSource[T]` generalizes `Source[K, V]`, and sources written
  for v0.1 had to keep working.
- **Decision:** `type Source[K comparable, V any] = ValueSource[map[K]V]`. The two
  are the same type, and type inference in `New` still works.
- **Rejected:** two separate interfaces with the same methods, which would
  duplicate the contract and its documentation.

### The reload uses the context of Start

- **Context:** several callers may wait for the same reload, and any of them may
  be cancelled, for example when a webhook request ends.
- **Decision:** the reload runs with the context given to `Start`. The context
  given to `Refresh` only limits how long that caller waits.
- **Rejected:** loading with the caller's context, where one cancelled caller
  would make the reload fail for all the others.

### An extra round instead of stale data

- **Context:** a `Refresh` that arrives during a reload may be about a change that
  the reload did not see, because it had already read the data.
- **Decision:** the caller waits for one more round after the current reload. All
  calls that arrive in the meantime share it, so there is at most one extra.
- **Rejected:** returning the result of the reload in progress. It is simpler, but
  it would report success with data from before the change, until the next TTL.

### A refused version is remembered, and ForceRefresh accepts it

- **Context:** `WithMinRatio` refuses reloads that shrink the data too much. The
  version of the source still differs from the one in memory, so every TTL would
  load everything again only to refuse it again.
- **Decision:** remember the refused version and do not load it again while the
  source stays there. `ForceRefresh` ignores the ratio, to accept a legitimate
  drop.
- **Rejected:** retrying on every TTL, which recovers by itself if the origin
  completes its data without changing the version, but repeats a full load, a log
  and a hook call each time, and offers no way to accept a legitimate drop. The
  cost of the decision is that such an origin needs a `ForceRefresh`.

### Refresh returns ErrSizeDrop at a version already refused

- **Context:** at a refused version, `Refresh` loads nothing, so it has no new
  error to report.
- **Decision:** return the original refusal, which wraps `ErrSizeDrop`, without
  logging it or calling the hook again.
- **Rejected:** returning nil, which would tell the caller that the data is up to
  date when it is not.

### ForceRefresh always loads

- **Context:** some changes do not affect the version, such as the deletion of an
  old row with `max(updated_at)`.
- **Decision:** `ForceRefresh` loads without calling `Version`, so it also covers
  those changes.
- **Rejected:** checking the version first and ignoring only the ratio, which
  would leave no way to pick up such changes.

### A round shared with ForceRefresh is forced for everyone

- **Context:** `Refresh` and `ForceRefresh` calls may wait for the same round.
- **Decision:** if any of them is a `ForceRefresh`, the whole round is forced and
  all of them get its result.
- **Rejected:** separate rounds. They would load twice, and the plain `Refresh`
  could report a refusal of data that is accepted right after.

### Leaving a refused version and coming back evaluates it again

- **Context:** the source may go from the refused version to another one and then
  back.
- **Decision:** forget the refused version as soon as the source reports a
  different one. If it comes back, its data is loaded and evaluated again.
- **Rejected:** keeping a list of every refused version. Coming back is a change
  like any other, and the data may be different this time.
