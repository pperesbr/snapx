# snapx

Generic auto-refreshing in-memory snapshots for Go.

[![Go Reference](https://pkg.go.dev/badge/github.com/pperesbr/snapx.svg)](https://pkg.go.dev/github.com/pperesbr/snapx)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

- [Why](#why)
- [Mental model](#mental-model)
- [Install](#install)
- [Quick start](#quick-start)
- [How it works](#how-it-works)
- [Writing a Source](#writing-a-source)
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

    class Source~K, V~ {
        <<interface>>
        +Load(ctx) (map[K]V, int64, error)
        +Version(ctx) (int64, error)
    }
    class Startable {
        <<interface>>
        +Start(ctx) error
    }
    class Snapshot~K, V~ {
        +Start(ctx) error
        +Get(key K) (V, bool)
        +Len() int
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
    }
    class ReloadInfo {
        +Name string
        +Len int
        +Version int64
        +Duration time.Duration
        +Err error
    }

    Snapshot ..|> Startable : implements
    Snapshot --> Source : loads from
    Group o-- Startable : starts in order
    Option ..> Snapshot : configures, via New
    Snapshot ..> ReloadInfo : passes to the WithOnReload hook
```

`New` creates a `Snapshot` from a `Source` and any number of `Option`s. Anything
with a `Start(ctx) error` method is a `Startable`, so your own components can go
into a `Group` too.

### The life cycle

`Start` blocks until the initial load finishes. If it returns nil, the data is
there. From then on, a background loop checks the version once per TTL.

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
            loop every TTL, until ctx is done
                Snapshot->>Source: Version(ctx)
                Source-->>Snapshot: version, error
                alt version changed
                    Snapshot->>Source: Load(ctx)
                    Source-->>Snapshot: map, version, error
                    alt loaded
                        Snapshot->>Snapshot: swap the map atomically
                    else error
                        Snapshot->>Snapshot: log it, keep the current data
                    end
                else same version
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
on the side, and only then does the snapshot's pointer move to it.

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

A `Source` is two methods:

```go
type Source[K comparable, V any] interface {
	Load(ctx context.Context) (map[K]V, int64, error)
	Version(ctx context.Context) (int64, error)
}
```

**The version** is any `int64` that changes when the data changes. A common
choice is `max(updated_at)`. It does not have to grow: snapx reloads whenever
the version is *different* from the one in memory, so it also recovers when the
origin is restored from a backup and the version goes down.

**`Version`** returns only the current version. It runs once per TTL, so keep it
cheap.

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

The hook is called after the initial load, after each later load, and after each
version check that fails. It is not called when the version has not changed, nor
for background failures caused by `ctx` being cancelled.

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

On failure, `Len` and `Version` describe the data still in memory.

> [!IMPORTANT]
> The hook runs **synchronously**, inside the update loop (or inside `Start`, for
> the initial load). It must be fast and must not block: while it runs, no
> further updates happen. For anything slow, hand the work off to another
> goroutine.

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
- **No restart.** Once `ctx` is done, the snapshot cannot be started again:
  `Start` returns `ErrAlreadyStarted`. Create a new one with `New`.

## License

[MIT](LICENSE)
