# snapx

Generic auto-refreshing in-memory snapshots for Go.

[![Go Reference](https://pkg.go.dev/badge/github.com/pperesbr/snapx.svg)](https://pkg.go.dev/github.com/pperesbr/snapx)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**New here?** Take the [visual training](https://pperesbr.github.io/snapx/) (English and Portuguese),
with diagrams, an interactive simulator and a quiz.

- [Why](#why)
- [Mental model](#mental-model)
- [Install](#install)
- [Quick start](#quick-start)
- [How it works](#how-it-works)
- [Writing a Source](#writing-a-source)
- [Refreshing on demand](#refreshing-on-demand)
- [Guarding against partial data](#guarding-against-partial-data)
- [Beyond maps: Value](#beyond-maps-value)
- [Using with ports and adapters](#using-with-ports-and-adapters)
- [Options](#options)
- [Caveats](#caveats)
- [License](#license)

## Why

Services that process a stream of events often need to enrich each one with
reference data: which site a device belongs to, which plan a user is on. That
data is small, changes rarely and is read all the time. Querying the database
for every event is slow, and it ties your throughput to the database.

The usual answer is to keep a copy in memory. Then every service, for every
data set, rewrites the same code: load at startup, poll for changes, swap the
data safely, survive an unavailable database.

snapx is that code, written once:

- **Any origin.** You write only the queries. Databases, HTTP APIs and files
  all work the same way.
- **Any type.** Keys and values are generic, so there are no type assertions.
- **Lock-free reads.** `Get` is an atomic pointer load and a map lookup.
- **Cheap refreshes.** The data is loaded again only when its version changes.
- **Resilient.** If the origin fails, the current data keeps being served.
- **No dependencies** beyond the standard library.

It fits data that can be loaded whole into memory and may be slightly out of
date, by up to the refresh interval plus the time a load takes.

## Mental model

There are three roles:

| Role | Responsibility |
|---|---|
| **`Source`** | Knows *where* the data is and *how* to load it. You write one per data set. |
| **`Snapshot`** | Keeps an up-to-date copy in memory. Provided by snapx, the same for every type. |
| **Consumers** | Your code. They only call `Get` and know nothing about the origin. |

For data that is not a simple map, [`Value`](#beyond-maps-value) plays the role of
the `Snapshot` and holds any type.

A **`Group`** ties them together at startup: it starts every snapshot, in order,
before your service begins to work.

```mermaid
flowchart LR
    subgraph origins["Origins"]
        PG[("PostgreSQL")]
        CH[("ClickHouse")]
        API["HTTP API"]
    end

    subgraph sources["Sources (you write these)"]
        DS["DeviceSource"]
        SS["SiteSource"]
        US["UserSource"]
    end

    subgraph snapshots["Snapshots (in memory)"]
        D["Snapshot[string, Device]"]
        S["Snapshot[string, Site]"]
        U["Snapshot[int64, User]"]
    end

    subgraph consumers["Consumers"]
        C1["Event handler"]
        C2["Report job"]
    end

    PG --> DS --> D
    CH --> SS --> S
    API --> US --> U

    D -->|Get| C1
    S -->|Get| C1
    S -->|Get| C2
    U -->|Get| C2

    G["Group"] -.->|Start| D
    G -.->|Start| S
    G -.->|Start| U
```

## Install

```sh
go get github.com/pperesbr/snapx
```

## Quick start

This program is complete. Its source lives in memory, so you can run it as is
and watch a change being picked up.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"maps"
	"sync"
	"time"

	"github.com/pperesbr/snapx"
)

type Device struct {
	Name string
	Site string
}

// DeviceSource stands in for a real origin, such as a database.
type DeviceSource struct {
	mu      sync.Mutex
	devices map[string]Device
	version int64
}

// Load returns all the data and its version.
func (s *DeviceSource) Load(ctx context.Context) (map[string]Device, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.devices), s.version, nil // always a new map
}

// Version returns only the version.
func (s *DeviceSource) Version(ctx context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version, nil
}

// Put changes the data, and therefore its version.
func (s *DeviceSource) Put(id string, d Device) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.devices[id] = d
	s.version++
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // stops the background updates

	src := &DeviceSource{devices: make(map[string]Device)}
	src.Put("dev-1", Device{Name: "router-1", Site: "london"})

	// K and V are inferred from the source.
	devices := snapx.New("devices", src, snapx.WithTTL(time.Second))

	var group snapx.Group
	group.Add(devices) // add as many snapshots as you need
	if err := group.Start(ctx); err != nil {
		log.Fatal(err)
	}

	// The data is already loaded here.
	d, ok := devices.Get("dev-1")
	fmt.Println(d.Site, ok) // london true

	// Change the origin: the snapshot catches up by itself.
	src.Put("dev-1", Device{Name: "router-1", Site: "paris"})
	time.Sleep(2 * time.Second)

	d, ok = devices.Get("dev-1")
	fmt.Println(d.Site, ok) // paris true
}
```

## How it works

### The types

```mermaid
classDiagram
    direction LR

    class ValueSource~T~ {
        <<interface>>
        +Load(ctx) (T, int64, error)
        +Version(ctx) (int64, error)
    }
    class Source~K, V~ {
        <<alias>>
        ValueSource[map[K]V]
    }
    class Startable {
        <<interface>>
        +Start(ctx) error
    }
    class Snapshot~K, V~ {
        +Start(ctx) error
        +Get(key K) (V, bool)
        +Len() int
        +Refresh(ctx) error
        +ForceRefresh(ctx) error
        +Name() string
        +Version() int64
        +LastReload() time.Time
    }
    class Value~T~ {
        +Start(ctx) error
        +Load() T
        +Refresh(ctx) error
        +ForceRefresh(ctx) error
        +Name() string
        +Version() int64
        +LastReload() time.Time
    }
    class Group {
        +Add(items ...Startable)
        +Start(ctx) error
    }
    class Option {
        <<function>>
        WithTTL(d)
        WithLogger(l)
        WithOnReload(fn)
        WithMinRatio(r)
    }
    class ReloadInfo {
        +Name string
        +Len int
        +Version int64
        +Duration time.Duration
        +Err error
    }

    Source ..> ValueSource : alias of
    Snapshot --> Source : loads from
    Value --> ValueSource : loads from
    Snapshot ..|> Startable : implements
    Value ..|> Startable : implements
    Group o-- Startable : starts in order
    Option ..> Snapshot : configures, via New
    Option ..> Value : configures, via NewValue
    Snapshot ..> ReloadInfo : passes to the hook
    Value ..> ReloadInfo : passes to the hook
```

`New` creates a `Snapshot` from a `Source` and any number of `Option`s, and
`NewValue` does the same for a `Value` and a `ValueSource`. Anything
with a `Start(ctx) error` method is a `Startable`, so your own components can go
into a `Group` too.

### The life cycle

`Start` blocks until the initial load finishes. If it returns nil, the data is
there. From then on, a background loop checks the version once per TTL, or right
away when you call `Refresh`.

```mermaid
sequenceDiagram
    participant App
    participant Group
    participant Snapshot
    participant Source
    participant Consumer

    App->>Group: Start(ctx)
    Group->>Snapshot: Start(ctx)
    Snapshot->>Source: Load(ctx)
    Source-->>Snapshot: map, version, error

    alt initial load failed
        Snapshot-->>Group: error
        Group-->>App: error naming the snapshot
    else loaded
        Snapshot->>Snapshot: store the map
        Snapshot-->>Group: nil
        Group-->>App: nil, ready to work

        par in the background
            loop every TTL or Refresh, until ctx is done
                Snapshot->>Source: Version(ctx)
                Source-->>Snapshot: version, error
                alt version changed
                    Snapshot->>Source: Load(ctx)
                    Source-->>Snapshot: map, version, error
                    alt loaded
                        Snapshot->>Snapshot: swap the map atomically
                    else error, or refused by WithMinRatio
                        Snapshot->>Snapshot: log it, keep the current data
                    end
                else same version, or still the refused one
                    Snapshot->>Snapshot: nothing to do
                else error
                    Snapshot->>Snapshot: log it, keep the current data
                end
            end
        and all the time
            Consumer->>Snapshot: Get(key)
            Snapshot-->>Consumer: value, found
        end
    end
```

A few details:

- **Before `Start`**, the snapshot is empty: `Get` reports "not found" and never
  panics.
- **If the initial load fails**, `Start` returns the error and may be called
  again, so you can retry at startup. After a successful `Start`, further calls
  return `ErrAlreadyStarted`.
- **If a snapshot in a `Group` fails**, the ones after it are not started, and
  the ones before it keep running until `ctx` is done. Cancel `ctx` in that case.
- **After `ctx` is done**, updates stop, but `Get` still serves the last data.

### The atomic swap

Readers never wait and never see a half-built map. The new map is built entirely
on the side, and only then does the snapshot's pointer move to it. The version
and the load time move along with the data, in the same step.

```mermaid
flowchart LR
    subgraph before["While Load runs"]
        direction LR
        G1["Get"] --> P1(["pointer"]) --> M1["current map<br/>complete, being read"]
        N1["new map<br/>still being built"]
    end

    subgraph after["After the swap"]
        direction LR
        G2["Get"] --> P2(["pointer"]) --> M2["new map<br/>complete, being read"]
        O2["old map<br/>freed by the GC"]
    end

    before ==>|"one atomic store"| after
```

During a reload both maps exist at once, so allow for about twice the memory.

## Writing a Source

A `Source` is any type with these two methods:

```go
Load(ctx context.Context) (map[K]V, int64, error)
Version(ctx context.Context) (int64, error)
```

**The version** is any `int64` that changes when the data changes. A common
choice is `max(updated_at)`. It does not have to grow: snapx reloads whenever
the version is *different* from the one in memory, so it also recovers when the
origin is restored from a backup and the version goes down.

**`Version`** returns only the current version. It runs at least once per TTL, so
keep it cheap.

**`Load`** returns all the data and its version. Three rules:

1. **Read the version before the data**, or in the same query. Read afterwards,
   it may already include a change that your data does not, and that change would
   be missed. Read before, the worst case is one extra reload.
2. **Build a new map on every call.** The returned map belongs to the snapshot
   from then on: do not keep a reference to it, and do not modify it.
3. **Compute the version exactly as `Version` does.** If the two disagree, the
   data is reloaded on every TTL.

snapx sets no timeouts, and a call that hangs stalls the updates. Set your own,
as below.

Here is a source for PostgreSQL using `database/sql`:

```go
package postgres

import (
	"context"
	"database/sql"
	"time"
)

type Site struct {
	Name    string
	Country string
}

type SiteSource struct {
	DB *sql.DB
}

// Version uses microseconds, the full resolution of a PostgreSQL timestamp.
func (s *SiteSource) Version(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var v int64
	err := s.DB.QueryRowContext(ctx, `
		SELECT COALESCE(EXTRACT(EPOCH FROM max(updated_at)) * 1000000, 0)::bigint
		FROM sites`).Scan(&v)
	return v, err
}

func (s *SiteSource) Load(ctx context.Context) (map[string]Site, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	version, err := s.Version(ctx) // before the data
	if err != nil {
		return nil, 0, err
	}

	rows, err := s.DB.QueryContext(ctx, `SELECT code, name, country FROM sites`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	sites := make(map[string]Site) // a new map on every call
	for rows.Next() {
		var code string
		var site Site
		if err := rows.Scan(&code, &site.Name, &site.Country); err != nil {
			return nil, 0, err
		}
		sites[code] = site
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return sites, version, nil
}
```

Note that it does not import snapx: having the two methods is enough.

### Adding a lookup in three steps

```mermaid
flowchart LR
    A["<b>Step 1: Write the Source</b><br/>Load and Version"]
    B["<b>Step 2: Create and register it</b><br/>New, then Group.Add"]
    C["<b>Step 3: Pass the Snapshot</b><br/>to whoever calls Get"]
    A --> B --> C
```

```go
sites := snapx.New("sites", &postgres.SiteSource{DB: db}) // step 2
group.Add(sites)

handler := NewEventHandler(sites) // step 3
```

## Refreshing on demand

By default a change is noticed within one TTL. If the origin can tell you that
something changed, call `Refresh` to check it right away:

```go
// Called by whatever tells your app that the sites have changed.
func onSitesChanged(ctx context.Context, sites *snapx.Snapshot[string, postgres.Site]) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := sites.Refresh(ctx); err != nil {
		slog.Error("refresh sites", "err", err)
	}
}
```

The trigger is up to your app: a NATS or Kafka message, a webhook, a PostgreSQL
`LISTEN/NOTIFY`, a signal. snapx does not depend on any of them. Keep the TTL as a
safety net for notifications that get lost.

`Refresh` does the same as the periodic check: it calls `Version`, and calls
`Load` only if the version has changed. It is safe to call often and from many
goroutines:

- **Reloads never overlap**, whether they come from the TTL or from `Refresh`.
- **You never get stale data.** A change made before the call is always taken
  into account. If a reload is already running, it may have read the data before
  your change, so `Refresh` waits for one more round.
- **Calls are merged.** However many calls arrive during a reload, they share
  that single extra round.

```mermaid
sequenceDiagram
    participant A as Caller A
    participant B as Callers B, C, D
    participant Snapshot
    participant Source

    A->>Snapshot: Refresh(ctx)
    Snapshot->>Source: Version(ctx), then Load(ctx)
    Note over Source: the data changes again
    B->>Snapshot: Refresh(ctx), during the reload
    Source-->>Snapshot: data from before the change
    Snapshot-->>A: nil
    Note over Snapshot: one extra round for B, C and D
    Snapshot->>Source: Version(ctx), then Load(ctx)
    Source-->>Snapshot: data from after the change
    Snapshot-->>B: nil
```

The `ctx` given to `Refresh` limits only how long the caller waits: the reload
itself uses the context given to `Start`, so a caller that gives up does not
affect the others. Until the initial load succeeds, `Refresh` returns
`ErrNotStarted`. Once the context given to `Start` is done, it returns the error
of that context.

## Guarding against partial data

Sometimes the origin answers without errors but with little data, for example
while a table is being rebuilt. `WithMinRatio` refuses a reload that shrinks the
data too much:

```go
sites := snapx.New("sites", src,
	snapx.WithMinRatio(0.9), // refuse to lose more than 10% of the items
)
```

When a reload is refused, the current data is kept, the refusal is logged, and
the `WithOnReload` hook receives an error wrapping `ErrSizeDrop`.

The refused version is remembered. While the source stays at that version, the
data is **not** loaded again, and `Refresh` returns the same `ErrSizeDrop`. As soon
as the version changes, the new data is evaluated.

If the drop is legitimate, accept it with `ForceRefresh`, which always loads the
data, without checking the version and ignoring `WithMinRatio`:

```go
if err := sites.Refresh(ctx); errors.Is(err, snapx.ErrSizeDrop) {
	// After someone has confirmed that the drop is expected:
	err = sites.ForceRefresh(ctx)
}
```

```mermaid
flowchart TB
    R["TTL or Refresh"] --> V{"Has the version<br/>changed?"}
    V -->|no| K["Keep the current data"]
    V -->|yes| Q{"Is it the version<br/>already refused?"}
    Q -->|yes| K
    Q -->|no| L["Load"]
    L --> S{"new size / current size<br/>below the ratio?"}
    S -->|no| W["Swap in the new data"]
    S -->|yes| X["Refuse: ErrSizeDrop<br/>remember the version"]
    X --> K
    F["ForceRefresh"] --> FL["Load"] --> W
```

The ratio does not apply to the initial load, since there is nothing to compare
it with.

## Beyond maps: Value

Some data is not a single map: a struct of settings, a sorted slice, or several
maps that must always change together. `Value` holds any type and works just like
`Snapshot`, with `Load` in place of `Get`:

```go
// Topology combines two data sets that must be consistent with each other.
type Topology struct {
	Sites   map[string]Site
	Devices map[string]Device
}

// Len is optional. It enables ReloadInfo.Len and WithMinRatio.
func (t *Topology) Len() int { return len(t.Sites) + len(t.Devices) }

// TopologySource implements snapx.ValueSource[*Topology].
type TopologySource struct{ /* ... */ }

func (s *TopologySource) Load(ctx context.Context) (*Topology, int64, error) { /* ... */ }
func (s *TopologySource) Version(ctx context.Context) (int64, error)         { /* ... */ }
```

```go
topology := snapx.NewValue("topology", &TopologySource{})
group.Add(topology) // a Value goes into a Group like any Snapshot

t := topology.Load() // call it once and use the result throughout
site := t.Sites[t.Devices["dev-1"].SiteCode]
```

Two things to keep in mind:

- **The value is shared and must be treated as immutable.** Every caller of
  `Load` gets the same one. Never modify it: the source must return a new value
  each time.
- **Before the initial load, `Load` returns the zero value of `T`**, which is nil
  for a pointer. After a successful `Start` this is no longer a concern.

If your data is a plain map, prefer `Snapshot`: it is simpler to use and knows its
own size.

## Using with ports and adapters

In a hexagonal architecture, the domain should not know that snapx exists, and
it does not need to. Declare the interface you need in your own ports:

```go
package ports

// Lookup finds reference data by key.
type Lookup[K comparable, V any] interface {
	Get(key K) (V, bool)
	Len() int
}
```

Go interfaces are satisfied structurally, so a `*snapx.Snapshot[string, Site]`
already is a `Lookup[string, Site]`, with no adapter in between. Consumers
depend only on the port:

```go
type EventHandler struct {
	sites ports.Lookup[string, domain.Site]
}

func NewEventHandler(sites ports.Lookup[string, domain.Site]) *EventHandler {
	return &EventHandler{sites: sites}
}

func (h *EventHandler) Handle(e domain.Event) {
	if site, ok := h.sites.Get(e.SiteCode); ok {
		e.Country = site.Country
	}
	// ...
}
```

The same goes for the sources, which only need the right methods. That leaves
the composition root, usually `main`, as the only place that imports snapx:

```mermaid
flowchart TB
    main["main<br/>(composition root)"]
    snapx["snapx<br/>New, Group"]

    subgraph app["Your application"]
        handlers["handlers<br/>EventHandler"]
        ports["ports<br/>Lookup"]
        domain["domain<br/>Site, Event"]
        postgres["adapters/postgres<br/>SiteSource"]
    end

    main --> snapx
    main --> handlers
    main --> postgres
    handlers --> ports
    handlers --> domain
    postgres --> domain
```

The arrows are imports. Only `main` points to snapx, so moving a lookup to
another origin means changing the source there and nothing else.

It also makes tests simple: any type with `Get` and `Len`, such as one backed by
a plain map, can stand in for the snapshot.

## Options

| Option | Default | Description |
|---|---|---|
| `WithTTL(d time.Duration)` | 1 minute | Interval between version checks. Values ≤ 0 are ignored. |
| `WithLogger(l *slog.Logger)` | `slog.Default()` | Where loads and failures are logged. A nil logger is ignored. |
| `WithOnReload(fn func(ReloadInfo))` | none | Hook called after every reload attempt. |
| `WithMinRatio(r float64)` | not enforced | Refuses a reload that shrinks the data below `r` times its current size. Values outside `0 < r <= 1` are ignored. See [Guarding against partial data](#guarding-against-partial-data). |

The hook is called after the initial load, after each later load, and after each
version check that fails. It is not called when the version has not changed, when
the source is still at a version already refused by `WithMinRatio`, nor for
background failures caused by `ctx` being cancelled.

It is a good place for metrics. This example uses the standard `expvar` package:

```go
var (
	reloads  = expvar.NewMap("snapshot_reloads")
	failures = expvar.NewMap("snapshot_failures")
	items    = expvar.NewMap("snapshot_items")
)

func recordReload(info snapx.ReloadInfo) {
	if info.Err != nil {
		failures.Add(info.Name, 1)
		return
	}
	reloads.Add(info.Name, 1)

	n := new(expvar.Int)
	n.Set(int64(info.Len))
	items.Set(info.Name, n)
}
```

```go
sites := snapx.New("sites", src,
	snapx.WithTTL(30*time.Second),
	snapx.WithLogger(logger),
	snapx.WithOnReload(recordReload),
)
```

On failure, `Len` and `Version` describe the data still in memory. For a `Value`,
`Len` is -1 if the type has no `Len() int` method or nothing has been loaded yet.

> [!IMPORTANT]
> The hook runs **synchronously**, inside the update loop (or inside `Start`, for
> the initial load). It must be fast and must not block: while it runs, no
> further updates happen. For anything slow, hand the work off to another
> goroutine. It must not call `Refresh` or `ForceRefresh` on the same snapshot,
> since it would wait for itself.

To watch how old the data is, `LastReload` returns the time of the last
successful load. It does not advance when the version has not changed, so an old
value alone does not mean that something is wrong.

## Caveats

- **Version resolution.** If the version is in whole seconds, a change made in
  the same second as a load may be missed until the next change. Use
  milliseconds or microseconds if the origin has them.
- **Deleted rows.** `max(updated_at)` only notices the deletion of the most
  recent row. To notice the others, use soft deletes, or a version that also
  changes on deletion, such as a counter incremented on every write.
- **Lagging replicas.** If the source reads from replicas with different delays,
  for example behind a load balancer, the version may go back and forth. Each
  change causes a reload, possibly to older data. Point the source at a single
  replica.
- **Partial data at a stable version.** With `WithMinRatio`, a refused version is
  not loaded again. If the origin completes its data without changing the
  version, only `ForceRefresh` picks it up.
- **Separate reads.** Each reload is atomic, but `Get` and `Version` are two calls,
  and a reload may happen between them. Data that must be read together belongs
  in a single [`Value`](#beyond-maps-value).
- **No restart.** Once `ctx` is done, the snapshot cannot be started again:
  `Start` returns `ErrAlreadyStarted`. Create a new one with `New`.

## License

[MIT](LICENSE)
