package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/planner"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

type costQuery struct {
	Data      string       `json:"dataset"`
	Kind      string       `json:"kind"`
	Fit       bool         `json:"used_to_fit"`
	Plog      string       `json:"plog"`
	Work      planner.Work `json:"work_done"`
	Estimate  planner.Work `json:"work_estimated"`
	EstBytes  int64        `json:"estimated_bytes"`
	Bytes     int64        `json:"bytes_read"`
	Rows      int          `json:"rows"`
	MS        float64      `json:"median_ms"`
	Model     float64      `json:"ms_from_work_done"`
	Predicted float64      `json:"predicted_ms"`
	FromBytes float64      `json:"predicted_from_bytes_ms"`
}

// fields that make the questions of the cost study
var costFields = map[string]struct{ few, many, numbers, text []string }{
	"access":    {few: []string{"section", "status", "method"}, many: []string{"path"}, numbers: []string{"bytes"}, text: []string{"path"}},
	"generated": {few: []string{"service", "level", "status", "region"}, many: []string{"request_id", "user_id"}, numbers: []string{"latency_ms", "bytes"}, text: []string{"msg", "path"}},
}

const perKind = 8 // questions of each kind on each data set; every other one is used to fit

// studyCost asks many questions of two stores, fits the cost of each unit of
// work to half of them and predicts the time of the other half.
func studyCost(lines, rounds int, out string) error {
	if out == "" {
		return fmt.Errorf("give --out")
	}
	tmp, err := os.MkdirTemp("", "plog-cost-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	var all []*costQuery
	engines := map[string]*engine.Engine{}
	for _, name := range []string{"access", "generated"} {
		ds := datasets[name]
		if err := prepare(&ds, tmp, lines); err != nil {
			return err
		}
		e, err := engine.Open(config(ds, filepath.Join(tmp, name), wal.SyncNever))
		if err != nil {
			return err
		}
		defer e.Close()
		var docs []map[string]any
		n := 0
		if err := eachBatch(ds.file, lines, func(b [][]byte) error {
			for i := range b {
				if n++; n%997 == 0 {
					var d map[string]any
					if err := json.Unmarshal(b[i], &d); err != nil {
						return err
					}
					docs = append(docs, d)
				}
			}
			_, err := ingestBatches(e, b)
			return err
		}); err != nil {
			return err
		}
		if _, err := e.Seal(); err != nil {
			return err
		}
		engines[name] = e
		all = append(all, costQuestions(name, docs)...)
	}
	times := make([][]float64, len(all))
	for round := -1; round < rounds; round++ {
		for i, q := range all {
			res, took, err := timeQuery(engines[q.Data], q.Plog, engine.QueryOptions{Limit: 1 << 30})
			if err != nil {
				return fmt.Errorf("%s: %w", q.Plog, err)
			}
			if round < 0 {
				q.Rows, q.Bytes, q.EstBytes, q.Work = res.Count, res.Stats.BytesRead, res.Stats.EstimatedBytes, res.Work
				if q.Estimate, err = engines[q.Data].Estimate(q.Plog, engine.QueryOptions{}); err != nil {
					return err
				}
				continue
			}
			times[i] = append(times[i], took.Seconds()*1000)
		}
	}
	for i, q := range all {
		slices.Sort(times[i])
		q.MS = times[i][len(times[i])/2]
	}
	done := func(q *costQuery) []float64 { p := q.Work.Parts(); return p[:] }
	work := func(q *costQuery) []float64 { p := q.Estimate.Parts(); return p[:] }
	bytesOnly := func(q *costQuery) []float64 { return []float64{1, float64(q.EstBytes)} }
	pick := func(keep func(*costQuery) bool) (qs []*costQuery) {
		for _, q := range all {
			if keep(q) {
				qs = append(qs, q)
			}
		}
		return qs
	}
	fitted := pick(func(q *costQuery) bool { return q.Fit })
	held := pick(func(q *costQuery) bool { return !q.Fit })
	w, wb := fit(fitted, done), fit(fitted, bytesOnly)
	for _, q := range all {
		q.Model, q.Predicted, q.FromBytes = dot(w, done(q)), dot(w, work(q)), dot(wb, bytesOnly(q))
	}
	report := map[string]any{
		"questions_left_out_of_the_fit": map[string]any{
			"work done":      errorOf(held, func(q *costQuery) float64 { return q.Model }),
			"work estimated": errorOf(held, func(q *costQuery) float64 { return q.Predicted }),
			"bytes to read":  errorOf(held, func(q *costQuery) float64 { return q.FromBytes }),
			"questions":      len(held),
			"order_by_work":  concordance(held, func(q *costQuery) float64 { return q.Predicted }),
			"order_by_bytes": concordance(held, func(q *costQuery) float64 { return q.FromBytes }),
		},
	}
	for _, name := range []string{"access", "generated"} {
		a, b := pick(func(q *costQuery) bool { return q.Data != name }), pick(func(q *costQuery) bool { return q.Data == name })
		x := fit(a, done)
		report["fitted_on_the_other_data_set_then_"+name] = errorOf(b, func(q *costQuery) float64 { return dot(x, work(q)) })
	}
	var ns [planner.Units]float64
	for i := range ns {
		ns[i] = w[i] * 1e6
	}
	js, _ := json.MarshalIndent(report, "", " ")
	fmt.Printf("%s\nweights in ns %v\n", js, ns)
	for _, q := range held {
		fmt.Printf("%-10s %-26s %9.3f ms, from work done %9.3f, predicted %9.3f, from bytes %9.3f, rows %d of about %.0f  %s\n", q.Data, q.Kind, q.MS, q.Model, q.Predicted, q.FromBytes, q.Rows, q.Estimate.Rows, q.Plog)
	}
	return writeJSON(out, map[string]any{
		"commit": commit(), "when": time.Now().UTC(), "machine": machine(), "lines_at_most": lines, "rounds": rounds,
		"weights_ns": ns, "weight_names": []string{"query", "segment", "block", "row in a block", "value", "column byte", "line byte", "line returned"},
		"error": report, "queries": all,
		"notes": []string{
			"The weights are fitted to the work queries did. Predictions use the work the planner expects from footers alone.",
			"Each time is the median of the rounds. A query returns every matching line.",
			"An error is the factor by which a prediction is off, either way: 1 is exact.",
			"order is the share of pairs of questions whose predicted times are in the same order as their real times.",
		},
	})
}

// costQuestions makes questions of ten kinds out of values found in the data.
func costQuestions(name string, docs []map[string]any) (out []*costQuery) {
	r := rand.New(rand.NewSource(1))
	fs := costFields[name]
	one := func(s []string) string { return s[r.Intn(len(s))] }
	lit := func(v any) string { b, _ := json.Marshal(v); return string(b) }
	value := func(f string) string {
		for {
			if v := docs[r.Intn(len(docs))][f]; v != nil {
				return lit(v)
			}
		}
	}
	eq := func(fields []string) string { f := one(fields); return f + " = " + value(f) }
	over := func() string {
		f := one(fs.numbers)
		var vals []float64
		for _, d := range docs {
			if v, ok := d[f].(float64); ok {
				vals = append(vals, v)
			}
		}
		slices.Sort(vals)
		at := 1 - math.Pow(10, -3*r.Float64()) // from none to 99.9% left out
		return fmt.Sprintf("%s > %s", f, lit(vals[int(at*float64(len(vals)-1))]))
	}
	window := func() string {
		at, err := time.Parse(time.RFC3339, docs[r.Intn(len(docs))]["ts"].(string))
		if err != nil {
			panic(err)
		}
		d := time.Duration(math.Pow(10, 1+2*r.Float64())) * time.Minute // 10 minutes to 16 hours
		return fmt.Sprintf(`ts >= %q AND ts < %q`, at.UTC().Format(time.RFC3339), at.Add(d).UTC().Format(time.RFC3339))
	}
	piece := func() string {
		f := one(fs.text)
		for {
			s, ok := docs[r.Intn(len(docs))][f].(string)
			if words := strings.FieldsFunc(s, func(c rune) bool { return strings.ContainsRune(" /.,:?=\"", c) }); ok && len(words) > 0 {
				if w := words[r.Intn(len(words))]; len(w) > 2 {
					return fmt.Sprintf("%s CONTAINS %s", f, lit(w))
				}
			}
		}
	}
	kinds := []struct {
		name string
		make func() string
	}{
		{"few values", func() string { return eq(fs.few) }},
		{"two few-value fields", func() string { return eq(fs.few) + " AND " + eq(fs.few) }},
		{"either of two", func() string { return eq(fs.few) + " OR " + eq(fs.few) }},
		{"many values", func() string { return eq(fs.many) }},
		{"value never seen", func() string { return fmt.Sprintf("%s = %q", one(fs.many), fmt.Sprint("absent-", r.Int())) }},
		{"number above", over},
		{"few values, number above", func() string { return eq(fs.few) + " AND " + over() }},
		{"time window", window},
		{"time window, few values", func() string { return window() + " AND " + eq(fs.few) }},
		{"text", piece},
	}
	for _, k := range kinds {
		for i := range perKind {
			out = append(out, &costQuery{Data: name, Kind: k.name, Fit: i%2 == 0, Plog: k.make()})
		}
	}
	return out
}

func timeQuery(e *engine.Engine, q string, opts engine.QueryOptions) (*engine.Result, time.Duration, error) {
	runtime.GC()
	start := time.Now()
	res, err := e.Query(q, opts)
	return res, time.Since(start), err
}

func dot(w, x []float64) (s float64) {
	for i := range w {
		s += w[i] * x[i]
	}
	return s
}

// fit finds weights of zero or more that keep small the factor by which
// predicted times are off, being off by half counting as much as by double.
func fit(qs []*costQuery, parts func(*costQuery) []float64) []float64 {
	var x [][]float64
	for _, q := range qs {
		x = append(x, parts(q))
	}
	n := len(x[0])
	loss := func(w []float64) (s float64) {
		for i, q := range qs {
			d := math.Log(max(dot(w, x[i]), 1e-9) / q.MS)
			s += d * d
		}
		return s
	}
	// Start by giving each part an equal share of the time, then change one
	// weight at a time by ever smaller steps.
	w := make([]float64, n)
	for j := range n {
		units, ms := 0.0, 0.0
		for i, q := range qs {
			units, ms = units+x[i][j], ms+q.MS
		}
		if units > 0 {
			w[j] = ms / units / float64(n)
		}
	}
	best := loss(w)
	for step := 4.0; step > 1.0005; step = 1 + (step-1)*0.8 {
		for moved := true; moved; {
			moved = false
			for j := range n {
				old, kept := w[j], w[j]
				for _, next := range []float64{old * step, old / step} {
					w[j] = next
					if l := loss(w); l < best-1e-9 {
						best, kept, moved = l, next, true
					}
				}
				w[j] = kept
			}
		}
	}
	return w
}

// errorOf describes by what factor predictions miss.
func errorOf(qs []*costQuery, predict func(*costQuery) float64) map[string]float64 {
	var off []float64
	within := 0.0
	for _, q := range qs {
		p := max(predict(q), 1e-6)
		f := max(p/q.MS, q.MS/p)
		off = append(off, f)
		if f <= 2 {
			within++
		}
	}
	slices.Sort(off)
	return map[string]float64{"median": off[len(off)/2], "p90": off[len(off)*9/10], "worst": off[len(off)-1], "share_within_2x": within / float64(len(off))}
}

func concordance(qs []*costQuery, predict func(*costQuery) float64) float64 {
	same, n := 0.0, 0.0
	for i, a := range qs {
		for _, b := range qs[:i] {
			n++
			if (a.MS < b.MS) == (predict(a) < predict(b)) {
				same++
			}
		}
	}
	return same / n
}
