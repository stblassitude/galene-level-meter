package level

import (
	"math"
	"testing"
	"time"
)

func sine(amplitude float64) []float32 {
	samples := make([]float32, 48000)
	for i := range samples {
		samples[i] = float32(amplitude * math.Sin(2*math.Pi*1000*float64(i)/48000))
	}
	return samples
}

func approx(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.01 {
		t.Errorf("%s = %.3f, want %.3f", name, got, want)
	}
}

func TestSineLevels(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMeter(10 * time.Second)
	m.AddPacket(now, sine(0.1))

	s := m.Snapshot(now)
	approx(t, "RMS", s.RMSDBFS, -23.01)
	approx(t, "peak", s.PeakDBFS, -20)
	approx(t, "RMS from totals", 10*math.Log10(s.Energy/float64(s.Samples)), -23.01)
}

func TestWindowExpires(t *testing.T) {
	start := time.Unix(1000, 0)
	m := NewMeter(10 * time.Second)
	m.AddPacket(start, sine(1))
	m.AddPacket(start.Add(5*time.Second), sine(0.1))

	approx(t, "peak with both", m.Snapshot(start.Add(9*time.Second)).PeakDBFS, 0)
	approx(t, "peak after loud part", m.Snapshot(start.Add(10*time.Second)).PeakDBFS, -20)

	s := m.Snapshot(start.Add(time.Minute))
	approx(t, "expired RMS", s.RMSDBFS, FloorDBFS)
	approx(t, "expired peak", s.PeakDBFS, FloorDBFS)
	if s.Samples != 96000 || s.Packets != 2 {
		t.Errorf("totals must not expire, got %+v", s)
	}
}

func TestSilence(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMeter(time.Second)
	m.AddPacket(now, make([]float32, 960))
	s := m.Snapshot(now)
	approx(t, "RMS", s.RMSDBFS, FloorDBFS)
	approx(t, "peak", s.PeakDBFS, FloorDBFS)
}
