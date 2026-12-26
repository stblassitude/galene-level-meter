package galene

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/opus"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/stblassitude/galene-level-meter/internal/level"
	"github.com/stblassitude/galene-level-meter/internal/metrics"
)

const testGroup = "Test_Group"

// encodeSine returns 20 ms Opus packets of a stereo sine wave.
func encodeSine(t *testing.T, amplitude float64, packets int) [][]byte {
	t.Helper()
	encoder, err := opus.NewEncoder(opus.WithSampleRate(sampleRate), opus.WithChannels(channels),
		opus.WithBitrate(128000))
	if err != nil {
		t.Fatal(err)
	}
	const frame = sampleRate / 50
	result := make([][]byte, packets)
	pcm := make([]float32, frame*channels)
	buf := make([]byte, 1500)
	for p := range result {
		for i := range frame {
			v := float32(amplitude * math.Sin(2*math.Pi*1000*float64(p*frame+i)/sampleRate))
			pcm[2*i], pcm[2*i+1] = v, v
		}
		n, err := encoder.EncodeFloat32(pcm, buf)
		if err != nil {
			t.Fatal(err)
		}
		result[p] = append([]byte(nil), buf[:n]...)
	}
	return result
}

func near(got, want, tolerance float64) bool {
	return math.Abs(got-want) <= tolerance
}

func TestTrackDecoderLevels(t *testing.T) {
	now := time.Unix(1000, 0)
	meter := level.NewMeter(10 * time.Second)
	d, err := newTrackDecoder(meter)
	if err != nil {
		t.Fatal(err)
	}
	for i, payload := range encodeSine(t, 0.1, 100) {
		d.handle(now, uint16(65500+i), payload) // wraps around
	}
	s := meter.Snapshot(now)
	if !near(s.RMSDBFS, -23, 0.5) || !near(s.PeakDBFS, -20, 1) {
		t.Errorf("RMS %.2f, peak %.2f, want about -23 and -20", s.RMSDBFS, s.PeakDBFS)
	}
	if s.Packets != 100 || s.Lost != 0 || s.DecodeErrors != 0 {
		t.Errorf("unexpected totals %+v", s)
	}
	if s.Samples != 100*960*2 {
		t.Errorf("samples = %d", s.Samples)
	}
}

func TestTrackDecoderSequence(t *testing.T) {
	now := time.Unix(1000, 0)
	meter := level.NewMeter(time.Second)
	d, err := newTrackDecoder(meter)
	if err != nil {
		t.Fatal(err)
	}
	payload := encodeSine(t, 0.1, 1)[0]
	// 12 and 13 are lost, then 13 arrives late and 14 is duplicated.
	for _, seq := range []uint16{10, 11, 14, 13, 14, 15} {
		d.handle(now, seq, payload)
	}
	d.handle(now, 16, nil)          // padding
	d.handle(now, 17, []byte{0xff}) // truncated
	s := meter.Snapshot(now)
	if s.Packets != 4 || s.Lost != 2 || s.DecodeErrors != 1 {
		t.Errorf("packets %d, lost %d, errors %d, want 4, 2, 1", s.Packets, s.Lost, s.DecodeErrors)
	}
}

func TestWantedGroups(t *testing.T) {
	m := &Manager{config: Config{
		Groups:  []string{"private"},
		Include: regexp.MustCompile("^Saal"),
		Exclude: regexp.MustCompile("More$"),
	}}
	got := m.wantedGroups([]string{"Saal_1_0_Floor", "Saal_1_2_More", "test"})
	if len(got) != 2 || !got["private"] || !got["Saal_1_0_Floor"] {
		t.Errorf("got %v", got)
	}
}

// fakeGalene serves one public group with one publisher.
func fakeGalene(t *testing.T, packets [][]byte) *httptest.Server {
	var server *httptest.Server
	status := func() map[string]any {
		return map[string]any{
			"name":     testGroup,
			"location": server.URL + "/group/" + testGroup + "/",
			"endpoint": "ws" + strings.TrimPrefix(server.URL, "http") + "/ws",
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/public-groups.json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{status()})
	})
	mux.HandleFunc("/group/"+testGroup+"/.status", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(status())
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		serveClient(t, ws, packets)
	})
	server = httptest.NewServer(mux)
	return server
}

func serveClient(t *testing.T, ws *websocket.Conn, packets [][]byte) {
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Error(err)
		return
	}
	defer pc.Close()
	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "audio", "s")
	if err != nil {
		t.Error(err)
		return
	}
	if _, err := pc.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionSendonly,
	}); err != nil {
		t.Error(err)
		return
	}

	done := make(chan struct{})
	defer close(done)
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state != webrtc.PeerConnectionStateConnected {
			return
		}
		go func() {
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for _, payload := range packets {
				select {
				case <-done:
					return
				case <-ticker.C:
					_ = track.WriteSample(media.Sample{Data: payload, Duration: 20 * time.Millisecond})
				}
			}
		}()
	})

	for {
		var msg message
		if err := ws.ReadJSON(&msg); err != nil {
			return
		}
		switch msg.Type {
		case "handshake":
			err = ws.WriteJSON(message{Type: "handshake", Version: []string{"2"}})
		case "join":
			if msg.Group != testGroup || msg.Username == nil || *msg.Username != "meter" {
				t.Errorf("unexpected join %+v", msg)
			}
			err = ws.WriteJSON(message{Type: "joined", Kind: "join", Group: msg.Group,
				RTCConfiguration: &webrtc.Configuration{}})
		case "request":
			var offer webrtc.SessionDescription
			if offer, err = pc.CreateOffer(nil); err != nil {
				break
			}
			gathered := webrtc.GatheringCompletePromise(pc)
			if err = pc.SetLocalDescription(offer); err != nil {
				break
			}
			<-gathered
			username := "speaker"
			err = ws.WriteJSON(message{Type: "offer", ID: "stream1", Label: "camera",
				Username: &username, SDP: pc.LocalDescription().SDP})
		case "answer":
			err = pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: msg.SDP})
		case "ice":
			err = pc.AddICECandidate(*msg.Candidate)
		}
		if err != nil {
			t.Errorf("fake server: %s: %v", msg.Type, err)
			return
		}
	}
}

// gather returns all series of the registry that have a group label.
func gather(t *testing.T, registry *metrics.Registry) map[string]float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(registry)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]float64)
	for _, f := range families {
		for _, m := range f.GetMetric() {
			result[f.GetName()] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	return result
}

func TestEndToEnd(t *testing.T) {
	server := fakeGalene(t, encodeSine(t, 0.1, 1000))
	defer server.Close()
	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	registry := metrics.NewRegistry(30 * time.Second)
	manager, err := NewManager(Config{
		Server: serverURL, Username: "meter", PollInterval: time.Second,
	}, registry)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		manager.Run(ctx)
	}()

	deadline := time.Now().Add(20 * time.Second)
	var got map[string]float64
	for got["galene_audio_packets_total"] < 50 {
		if time.Now().After(deadline) {
			t.Fatalf("timeout, metrics: %v", got)
		}
		time.Sleep(50 * time.Millisecond)
		got = gather(t, registry)
	}
	if got["galene_group_connected"] != 1 || got["galene_group_streams"] != 1 {
		t.Errorf("unexpected group metrics: %v", got)
	}
	if !near(got["galene_audio_rms_dbfs"], -23, 1) || !near(got["galene_audio_peak_dbfs"], -20, 1) {
		t.Errorf("RMS %.2f, peak %.2f, want about -23 and -20",
			got["galene_audio_rms_dbfs"], got["galene_audio_peak_dbfs"])
	}

	cancel()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("manager did not stop")
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if _, live := gather(t, registry)["galene_audio_rms_dbfs"]; !live {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stream metrics remain after shutdown")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
