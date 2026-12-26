# snapx

Go package that keeps an always up-to-date, in-memory copy of reference data
from any origin (a database, an HTTP API, a file...), so that services can enrich
events without querying the origin each time.

The module is public: `github.com/pperesbr/snapx`. Concrete sources (ClickHouse,
PostgreSQL...) do not belong here, they live in the applications that use it.

Read [docs/decisions.md](docs/decisions.md) before changing behavior. It records
why things are the way they are. Add an entry when a new design decision is made.

## Rules

- **Standard library only.** No dependencies, not even for tests.
- **Backward compatible.** Code written for any earlier version must compile and
  behave the same. New features are optional. Existing tests must keep passing
  unchanged; `compat_test.go` pins the v0.1 API.
- **English** for godoc, README, error messages and logs. Every exported
  identifier has a doc comment.
- **Generic examples** only (devices, sites, users). Nothing from private
  projects: no internal names, tables or architecture.
- **Show the API plan first** for new features, and wait for approval before
  writing code.
- **Tests** use `testing/synctest` for anything that involves time. No real sleeps.
- **Before every commit**: `gofmt`, `go vet` and `go test -race` must be clean.
- **Never create a tag without the maintainer's review.**
- **Never move or delete a published tag.** The Go module proxy keeps every
  version, so a moved tag causes checksum errors. Publish a new version instead.
- **`docs/` is ignored by git** except for the files listed in `.gitignore`. The
  others are private notes: do not commit them.

## Commands

```sh
gofmt -l .                        # must print nothing
go vet ./...
go test -race ./...
go test -race -count=100 ./...    # after touching engine.go, to catch flakiness
go test -race -run TestRefresh .  # a subset
```

## Files

| File | Role |
|---|---|
| `doc.go` | Package documentation. |
| `source.go` | `ValueSource[T]`, the contract for loading data, and its alias `Source[K, V]` for maps. |
| `engine.go` | `engine[T]`, unexported: all of the behavior (initial load, update loop, refresh rounds, minimum ratio, hook, logs). |
| `value.go` | `Value[T]`: public API over `engine[T]`, for any type. |
| `snapshot.go` | `Snapshot[K, V]`: public API over `engine[map[K]V]`, with `Get` and `Len`. |
| `options.go` | `Option`, the `With...` functions and `ReloadInfo`. |
| `group.go` | `Startable` and `Group`, which starts several items in order. |
| `errors.go` | Exported errors. |
| `site/index.html` | Bilingual (PT/EN) visual training, one static file with no build. Published to GitHub Pages by `.github/workflows/pages.yml`. Keep it in line with the API, like the README. |

Tests: `snapshot_test.go` and `group_test.go` date from v0.1. `refresh_test.go`
covers `Refresh`, `ForceRefresh` and `WithMinRatio`, `value_test.go` covers
`Value`, and `example_test.go` is the example shown in the godoc.

## How the engine works

- After the initial load, a single goroutine (`loop`) does all the loading, so
  loads never overlap. Keep it that way.
- `Refresh` and `ForceRefresh` do not load anything themselves. They join the
  `pending` round, wake the loop and wait. The loop takes the round *before*
  reading from the source, which is what guarantees that callers never get data
  from before their call.
- Data, size, version and load time live in one immutable `state`, swapped
  through a single atomic pointer. Reads never lock.
- `refused` is used only by the goroutine that loads, so it needs no lock.

## README

Its Go snippets must compile, and the names in its Mermaid diagrams must match
the code. Update both when the API changes.
