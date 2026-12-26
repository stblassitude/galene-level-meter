// Package metrics keeps the state of all groups and streams, and exports it to
// Prometheus.
package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stblassitude/galene-level-meter/internal/level"
)

// streamKey identifies a stream by its labels. Galene's stream IDs are random
// and change on every reconnect, so they are not used.
type streamKey struct {
	group, username, label string
}

type streamEntry struct {
	meter *level.Meter
	refs  int
}

type groupEntry struct {
	connected   bool
	streams     int
	disconnects uint64
}

// Registry holds the state of all groups and streams. It implements
// prometheus.Collector.
type Registry struct {
	window time.Duration

	mu            sync.Mutex
	groups        map[string]*groupEntry
	streams       map[streamKey]*streamEntry
	lastDiscovery time.Time
}

// NewRegistry returns a Registry whose meters use the given window.
func NewRegistry(window time.Duration) *Registry {
	return &Registry{
		window:  window,
		groups:  make(map[string]*groupEntry),
		streams: make(map[streamKey]*streamEntry),
	}
}

// AddGroup starts exporting a group.
func (r *Registry) AddGroup(group string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[group] = &groupEntry{}
}

// RemoveGroup stops exporting a group.
func (r *Registry) RemoveGroup(group string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.groups, group)
}

// SetConnected records whether the group has been joined.
func (r *Registry) SetConnected(group string, connected bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.groups[group]; g != nil {
		if g.connected && !connected {
			g.disconnects++
		}
		g.connected = connected
	}
}

// SetStreams records the number of streams offered in the group.
func (r *Registry) SetStreams(group string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.groups[group]; g != nil {
		g.streams = n
	}
}

// SetDiscovered records a successful fetch of the group list.
func (r *Registry) SetDiscovered(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastDiscovery = now
}

// Acquire returns the meter for a stream, and a function to call when the
// stream ends. Concurrent streams with identical labels share a meter, since
// Prometheus does not allow duplicate series.
func (r *Registry) Acquire(group, username, label string) (*level.Meter, func()) {
	key := streamKey{group, username, label}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.streams[key]
	if entry == nil {
		entry = &streamEntry{meter: level.NewMeter(r.window)}
		r.streams[key] = entry
	}
	entry.refs++

	return entry.meter, sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		entry.refs--
		if entry.refs == 0 {
			delete(r.streams, key)
		}
	})
}

var (
	groupLabels  = []string{"group"}
	streamLabels = []string{"group", "username", "label"}

	discoveryDesc = prometheus.NewDesc("galene_discovery_last_success_timestamp_seconds",
		"Time of the last successful fetch of the group list.", nil, nil)
	connectedDesc = prometheus.NewDesc("galene_group_connected",
		"Whether the meter has joined the group.", groupLabels, nil)
	streamsDesc = prometheus.NewDesc("galene_group_streams",
		"Number of streams with audio that are offered in the group.", groupLabels, nil)
	disconnectsDesc = prometheus.NewDesc("galene_group_disconnects_total",
		"Number of times the connection to a joined group was lost.", groupLabels, nil)

	rmsDesc = prometheus.NewDesc("galene_audio_rms_dbfs",
		"Average (RMS) level over the sliding window, in dBFS.", streamLabels, nil)
	peakDesc = prometheus.NewDesc("galene_audio_peak_dbfs",
		"Peak level over the sliding window, in dBFS.", streamLabels, nil)
	energyDesc = prometheus.NewDesc("galene_audio_energy_total",
		"Sum of the squares of all sample values.", streamLabels, nil)
	samplesDesc = prometheus.NewDesc("galene_audio_samples_total",
		"Number of decoded samples, counting each channel.", streamLabels, nil)
	packetsDesc = prometheus.NewDesc("galene_audio_packets_total",
		"Number of decoded RTP packets.", streamLabels, nil)
	lostDesc = prometheus.NewDesc("galene_audio_packets_lost_total",
		"Number of RTP packets that were lost or arrived too late.", streamLabels, nil)
	errorsDesc = prometheus.NewDesc("galene_audio_decode_errors_total",
		"Number of RTP packets that could not be decoded.", streamLabels, nil)
	lastPacketDesc = prometheus.NewDesc("galene_audio_last_packet_timestamp_seconds",
		"Time the last RTP packet was received, or 0 if there was none.", streamLabels, nil)
)

// Describe implements prometheus.Collector.
func (r *Registry) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		discoveryDesc, connectedDesc, streamsDesc, disconnectsDesc,
		rmsDesc, peakDesc, energyDesc, samplesDesc,
		packetsDesc, lostDesc, errorsDesc, lastPacketDesc,
	} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (r *Registry) Collect(ch chan<- prometheus.Metric) {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()

	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}

	gauge(discoveryDesc, timestamp(r.lastDiscovery))
	for name, g := range r.groups {
		connected := 0.0
		if g.connected {
			connected = 1
		}
		gauge(connectedDesc, connected, name)
		gauge(streamsDesc, float64(g.streams), name)
		counter(disconnectsDesc, float64(g.disconnects), name)
	}
	for key, entry := range r.streams {
		s := entry.meter.Snapshot(now)
		labels := []string{key.group, key.username, key.label}
		gauge(rmsDesc, s.RMSDBFS, labels...)
		gauge(peakDesc, s.PeakDBFS, labels...)
		counter(energyDesc, s.Energy, labels...)
		counter(samplesDesc, float64(s.Samples), labels...)
		counter(packetsDesc, float64(s.Packets), labels...)
		counter(lostDesc, float64(s.Lost), labels...)
		counter(errorsDesc, float64(s.DecodeErrors), labels...)
		gauge(lastPacketDesc, timestamp(s.LastPacket), labels...)
	}
}

func timestamp(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UnixMilli()) / 1000
}
