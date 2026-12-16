package snapx_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/pperesbr/snapx"
)

type Device struct{ Name, Site string }

// DeviceSource stands in for a real origin, such as a database.
type DeviceSource struct{}

func (DeviceSource) Load(context.Context) (map[string]Device, int64, error) {
	return map[string]Device{"10.0.0.1": {Name: "olt-01", Site: "SPO"}}, 1, nil
}

func (DeviceSource) Version(context.Context) (int64, error) { return 1, nil }

func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	devices := snapx.New("devices", DeviceSource{},
		snapx.WithTTL(30*time.Second),
		snapx.WithLogger(slog.New(slog.DiscardHandler)),
	)

	var g snapx.Group
	g.Add(devices)
	if err := g.Start(ctx); err != nil {
		log.Fatal(err)
	}

	d, ok := devices.Get("10.0.0.1")
	fmt.Println(d.Name, d.Site, ok)
	// Output: olt-01 SPO true
}
