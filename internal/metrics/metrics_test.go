package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func countSeries(t *testing.T, r *Registry, name string) int {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(r)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == name {
			return len(f.GetMetric())
		}
	}
	return 0
}

func TestStreamsWithSameLabelsShareMeter(t *testing.T) {
	r := NewRegistry(time.Second)
	m1, release1 := r.Acquire("g", "u", "camera")
	m2, release2 := r.Acquire("g", "u", "camera")
	if m1 != m2 {
		t.Fatal("expected a shared meter")
	}
	release1()
	release1() // releasing twice must be harmless
	if n := countSeries(t, r, "galene_audio_rms_dbfs"); n != 1 {
		t.Errorf("got %d series while a stream is live, want 1", n)
	}
	release2()
	if n := countSeries(t, r, "galene_audio_rms_dbfs"); n != 0 {
		t.Errorf("got %d series after all streams ended, want 0", n)
	}
}

func TestGroups(t *testing.T) {
	r := NewRegistry(time.Second)
	r.AddGroup("a")
	r.AddGroup("b")
	r.SetConnected("a", true)
	r.SetConnected("a", false)
	if n := countSeries(t, r, "galene_group_connected"); n != 2 {
		t.Errorf("got %d groups, want 2", n)
	}
	r.RemoveGroup("a")
	r.SetConnected("a", true) // late updates must not resurrect the group
	if n := countSeries(t, r, "galene_group_connected"); n != 1 {
		t.Errorf("got %d groups, want 1", n)
	}
}
