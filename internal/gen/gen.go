// Package gen produces log lines with a fixed random seed, for the demo,
// the tests and the measurements.
package gen

import (
	"fmt"
	"math/rand"
	"strings"
	"time"
)

// Options shapes the generated lines.
type Options struct {
	Seed     int64
	Start    time.Time
	Span     time.Duration // timestamps are spread evenly over [Start, Start+Span)
	Services int           // distinct service names; default 8
}

var (
	levels  = []string{"info", "info", "info", "info", "warn", "error", "debug"}
	regions = []string{"us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-south-1"}
	methods = []string{"GET", "GET", "GET", "POST", "PUT", "DELETE"}
	paths   = []string{"/api/v1/users", "/api/v1/orders", "/api/v1/items", "/healthz", "/login", "/api/v1/search", "/static/app.js"}
	msgs    = []string{
		"handled request", "request completed", "cache miss, fetched from origin", "retrying upstream call",
		"upstream timeout after %dms", "connection reset by peer", "slow query took %dms", "user not found",
		"rate limit applied", "token refreshed", "payload validation failed", "deadline exceeded",
	}
	statuses = []int{200, 200, 200, 200, 200, 200, 201, 204, 301, 400, 401, 403, 404, 404, 429, 500, 502, 503}
)

// Generator yields lines deterministically from its seed.
type Generator struct {
	opts Options
	rng  *rand.Rand
	i    int
	n    int
	svcs []string
}

// New makes a generator for n lines.
func New(n int, opts Options) *Generator {
	if opts.Services <= 0 {
		opts.Services = 8
	}
	if opts.Start.IsZero() {
		opts.Start = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	}
	if opts.Span <= 0 {
		opts.Span = 24 * time.Hour
	}
	g := &Generator{opts: opts, rng: rand.New(rand.NewSource(opts.Seed)), n: n}
	names := []string{"api", "web", "auth", "orders", "search", "billing", "notify", "worker", "gateway", "cache", "db-proxy", "scheduler"}
	for i := 0; i < opts.Services; i++ {
		g.svcs = append(g.svcs, names[i%len(names)]+map[bool]string{true: fmt.Sprint(i / len(names)), false: ""}[i >= len(names)])
	}
	return g
}

// Next returns the next line, or nil when n lines have been produced.
func (g *Generator) Next() []byte {
	if g.i >= g.n {
		return nil
	}
	r := g.rng
	frac := float64(g.i) / float64(g.n)
	// mostly in order, with some jitter so blocks are not perfectly sorted
	ts := g.opts.Start.Add(time.Duration(frac*float64(g.opts.Span)) + time.Duration(r.Intn(2000)-1000)*time.Millisecond)
	svc := g.svcs[r.Intn(len(g.svcs))]
	status := statuses[r.Intn(len(statuses))]
	level := levels[r.Intn(len(levels))]
	if status >= 500 {
		level = "error"
	}
	msg := msgs[r.Intn(len(msgs))]
	if strings.Contains(msg, "%d") {
		msg = fmt.Sprintf(msg, 100+r.Intn(5000))
	}
	lat := r.ExpFloat64() * 40
	if status >= 500 {
		lat += 500
	}
	line := fmt.Sprintf(`{"ts":%q,"service":%q,"level":%q,"status":%d,"method":%q,"path":%q,"region":%q,"latency_ms":%.1f,"bytes":%d,"user_id":%d,"request_id":"%08x-%04x","msg":%q}`,
		ts.UTC().Format(time.RFC3339Nano), svc, level, status, methods[r.Intn(len(methods))], paths[r.Intn(len(paths))], regions[r.Intn(len(regions))], lat, r.Intn(50000), r.Intn(10000), r.Uint32(), r.Intn(1<<16), msg)
	g.i++
	return []byte(line)
}
