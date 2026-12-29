package search

import (
	"errors"
	"math"
	"slices"

	"github.com/coder-main-software/shardlight/internal/index"
)

const maxBuckets = 1000

var ErrTooManyBuckets = errors.New("histogram exceeds 1000 buckets; use a larger interval")

// AggSpec asks for statistics over a numeric field, plus a histogram when Interval > 0.
type AggSpec struct {
	Field    string  `json:"field"`
	Interval float64 `json:"interval,omitempty"`
}

type Bucket struct {
	From  float64 `json:"from"`
	Count int     `json:"count"`
}

type Agg struct {
	Count   int      `json:"count"`
	Min     float64  `json:"min"`
	Max     float64  `json:"max"`
	Sum     float64  `json:"sum"`
	Avg     float64  `json:"avg"`
	Buckets []Bucket `json:"buckets,omitempty"`

	histogram map[float64]int
}

func (a *Agg) add(count int, lo, hi, sum float64) {
	if count == 0 {
		return
	}
	if a.Count == 0 {
		a.Min, a.Max = lo, hi
	}
	a.Count += count
	a.Min, a.Max, a.Sum = math.Min(a.Min, lo), math.Max(a.Max, hi), a.Sum+sum
}

func (a *Agg) bucket(from float64, n int) error {
	if a.histogram == nil {
		a.histogram = map[float64]int{}
	}
	a.histogram[from] += n
	if len(a.histogram) > maxBuckets {
		return ErrTooManyBuckets
	}
	return nil
}

func (a *Agg) observe(v, interval float64) error {
	a.add(1, v, v, v)
	if interval > 0 {
		return a.bucket(math.Floor(v/interval)*interval, 1)
	}
	return nil
}

// Merge combines partial results from segments or nodes.
func (a *Agg) Merge(o *Agg) error {
	a.add(o.Count, o.Min, o.Max, o.Sum)
	for from, n := range o.histogram {
		if err := a.bucket(from, n); err != nil {
			return err
		}
	}
	for _, bk := range o.Buckets { // decoded from a remote node
		if err := a.bucket(bk.From, bk.Count); err != nil {
			return err
		}
	}
	return nil
}

// Finish computes the derived values.
func (a *Agg) Finish() {
	if a.Count > 0 {
		a.Avg = a.Sum / float64(a.Count)
	}
	a.Buckets = a.Buckets[:0]
	for from, n := range a.histogram {
		a.Buckets = append(a.Buckets, Bucket{from, n})
	}
	slices.SortFunc(a.Buckets, func(x, y Bucket) int {
		if x.From < y.From {
			return -1
		}
		return 1
	})
}

type aggCollector struct {
	spec   AggSpec
	column *index.NumericColumn
	agg    Agg
}

func (c *aggCollector) collect(doc uint32) error {
	if c.column == nil {
		return nil
	}
	if v, ok := c.column.Get(doc); ok {
		return c.agg.observe(v, c.spec.Interval)
	}
	return nil
}
