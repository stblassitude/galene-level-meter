// Package level computes audio levels over a sliding time window.
package level

import (
	"math"
	"sync"
	"time"
)

// FloorDBFS is reported instead of negative infinity for digital silence, and
// when no audio was received during the window.
const FloorDBFS = -100.0

// Snapshot is the state of a Meter at one point in time.
type Snapshot struct {
	// RMSDBFS and PeakDBFS cover the sliding window. 0 dBFS is a sample value
	// of 1.0, so a full-scale sine wave has an RMS level of -3.01 dBFS.
	RMSDBFS  float64
	PeakDBFS float64

	// The remaining fields are totals since the meter was created.
	Energy       float64 // sum of squared sample values
	Samples      uint64  // number of samples, counting each channel
	Packets      uint64
	Lost         uint64
	DecodeErrors uint64
	LastPacket   time.Time // zero if no packet was received
}

// slot accumulates the audio received during one second.
type slot struct {
	second  int64
	energy  float64
	samples uint64
	peak    float64
}

// Meter accumulates audio levels. It is safe for concurrent use.
type Meter struct {
	mu     sync.Mutex
	slots  []slot // ring buffer, indexed by Unix time modulo its length
	totals Snapshot
}

// NewMeter returns a meter with the given window, which is rounded up to whole
// seconds.
func NewMeter(window time.Duration) *Meter {
	seconds := max(1, int(math.Ceil(window.Seconds())))
	return &Meter{slots: make([]slot, seconds)}
}

// AddPacket records the decoded samples of one packet received at time now.
func (m *Meter) AddPacket(now time.Time, samples []float32) {
	var energy, peak float64
	for _, s := range samples {
		v := float64(s)
		energy += v * v
		peak = max(peak, math.Abs(v))
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	second := now.Unix()
	s := &m.slots[second%int64(len(m.slots))]
	if s.second != second {
		*s = slot{second: second}
	}
	s.energy += energy
	s.samples += uint64(len(samples))
	s.peak = max(s.peak, peak)

	m.totals.Energy += energy
	m.totals.Samples += uint64(len(samples))
	m.totals.Packets++
	m.totals.LastPacket = now
}

// AddLost records packets that never arrived, or arrived too late.
func (m *Meter) AddLost(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.totals.Lost += uint64(n)
}

// AddDecodeError records a packet that could not be decoded.
func (m *Meter) AddDecodeError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.totals.DecodeErrors++
}

// Snapshot returns the levels for the window that ends at now.
func (m *Meter) Snapshot(now time.Time) Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	var energy, peak float64
	var samples uint64
	oldest := now.Unix() - int64(len(m.slots))
	for _, s := range m.slots {
		if s.second > oldest {
			energy += s.energy
			samples += s.samples
			peak = max(peak, s.peak)
		}
	}

	snapshot := m.totals
	snapshot.RMSDBFS = FloorDBFS
	if samples > 0 {
		snapshot.RMSDBFS = toDBFS(math.Sqrt(energy / float64(samples)))
	}
	snapshot.PeakDBFS = toDBFS(peak)
	return snapshot
}

func toDBFS(amplitude float64) float64 {
	if amplitude <= 0 {
		return FloorDBFS
	}
	return max(FloorDBFS, 20*math.Log10(amplitude))
}
