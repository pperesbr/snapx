package snapx

import (
	"context"
	"fmt"
)

// Startable is anything that can be started, such as a [Snapshot] or a [Value].
type Startable interface {
	// Start starts the item. Background work it leaves running must end when
	// ctx is done.
	Start(ctx context.Context) error
}

var (
	_ Startable = (*Snapshot[string, struct{}])(nil)
	_ Startable = (*Value[struct{}])(nil)
)

// Group starts several items in order. The zero value is ready to use.
//
// A Group is not safe for concurrent use.
type Group struct {
	items []Startable
}

// Add appends items to the group.
func (g *Group) Add(items ...Startable) {
	g.items = append(g.items, items...)
}

// Start starts the items one at a time, in the order they were added, and
// stops at the first error. The returned error wraps the cause and tells which
// item failed: by name, if it has a Name() string method, or else by position
// (from zero) and type.
//
// Items started before the failure keep running until ctx is done, so the
// caller should cancel ctx when Start fails.
func (g *Group) Start(ctx context.Context) error {
	for i, item := range g.items {
		if err := item.Start(ctx); err != nil {
			if n, ok := item.(interface{ Name() string }); ok {
				return fmt.Errorf("snapx: start %q: %w", n.Name(), err)
			}
			return fmt.Errorf("snapx: start item %d (%T): %w", i, item, err)
		}
	}
	return nil
}
