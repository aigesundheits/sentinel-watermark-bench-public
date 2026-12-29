package window

import "math"

// SPCAccumulator computes running mean and variance in O(1) space using Welford's algorithm.
type SPCAccumulator struct {
	Count   int64   `json:"count"`
	Mean    float64 `json:"mean"`
	M2      float64 `json:"m2"`
	Version uint64  `json:"version"` // Monotonic emission counter for ClickHouse ReplacingMergeTree
}

// Add incorporates a new observation into the running statistics.
func (a *SPCAccumulator) Add(value float64) {
	a.Count++
	delta := value - a.Mean
	a.Mean += delta / float64(a.Count)
	delta2 := value - a.Mean
	a.M2 += delta * delta2
}

// Variance returns the sample variance (or 0 if fewer than 2 observations exist).
func (a *SPCAccumulator) Variance() float64 {
	if a.Count < 2 {
		return 0
	}
	return a.M2 / float64(a.Count-1)
}

// StdDev returns the sample standard deviation.
func (a *SPCAccumulator) StdDev() float64 {
	return math.Sqrt(a.Variance())
}

// ControlLimits returns the 3-sigma lower and upper control limits (LCL, UCL).
func (a *SPCAccumulator) ControlLimits() (lcl, ucl float64) {
	sd := a.StdDev()
	return a.Mean - 3*sd, a.Mean + 3*sd
}
