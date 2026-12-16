// Package snapx keeps an always up-to-date, in-memory copy of reference data
// that comes from any origin (ClickHouse, Postgres, NetBox, a file...).
//
// A [Source] knows how to load the data and how to cheaply check its version.
// A [Snapshot] holds the loaded data, serves lock-free reads and reloads it in
// the background whenever the version changes. A [Group] starts several
// snapshots in order.
//
// Data that is not a simple map can be kept in a [Value], which holds a value of
// any type and works in the same way.
//
// Concrete sources are not part of this package: they belong to the
// applications that use it.
package snapx
