package galene

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/pion/opus"
	"github.com/pion/webrtc/v4"

	"github.com/stblassitude/galene-level-meter/internal/level"
	"github.com/stblassitude/galene-level-meter/internal/metrics"
)

const (
	sampleRate = 48000
	channels   = 2
	// maxPacketSamples is the size of the longest Opus packet, 120 ms.
	maxPacketSamples = sampleRate * 120 / 1000 * channels
)

// stream is a stream that is received from the server. Galene uses a separate
// peer connection for each stream.
type stream struct {
	pc  *webrtc.PeerConnection
	log *slog.Logger
}

func (c *client) newStream(id, username, label string) (*stream, error) {
	pc, err := c.api.NewPeerConnection(c.rtcConfig)
	if err != nil {
		return nil, fmt.Errorf("create peer connection: %w", err)
	}
	log := c.log.With("stream", id, "username", username, "label", label)

	// Errors from send are ignored in the callbacks: they mean that the
	// WebSocket is gone, which terminates the client.
	pc.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		if candidate != nil {
			init := candidate.ToJSON()
			_ = c.send(message{Type: "ice", ID: id, Candidate: &init})
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Info("stream state changed", "state", state.String())
	})
	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		if state == webrtc.ICEConnectionStateFailed {
			// The server replies with an offer that restarts ICE.
			_ = c.send(message{Type: "renegotiate", ID: id})
		}
	})
	pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		go drainRTCP(receiver)
		measure(track, c.registry, c.group, username, label, log)
	})
	return &stream{pc: pc, log: log}, nil
}

func (s *stream) addCandidate(candidate webrtc.ICECandidateInit) {
	if err := s.pc.AddICECandidate(candidate); err != nil {
		s.log.Warn("cannot add ICE candidate", "error", err)
	}
}

func (s *stream) close() {
	if err := s.pc.Close(); err != nil {
		s.log.Warn("cannot close peer connection", "error", err)
	}
}

// drainRTCP reads incoming RTCP, which is what makes the interceptors see the
// sender reports.
func drainRTCP(receiver *webrtc.RTPReceiver) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := receiver.Read(buf); err != nil {
			return
		}
	}
}

// measure decodes a track until it ends.
func measure(track *webrtc.TrackRemote, registry *metrics.Registry, group, username, label string, log *slog.Logger) {
	meter, release := registry.Acquire(group, username, label)
	defer release()

	d, err := newTrackDecoder(meter)
	if err != nil {
		log.Error("cannot create decoder", "error", err)
		return
	}
	for {
		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		d.handle(time.Now(), packet.SequenceNumber, packet.Payload)
	}
}

// trackDecoder feeds the RTP packets of a track to a meter.
type trackDecoder struct {
	meter   *level.Meter
	decoder opus.Decoder
	pcm     []float32
	started bool
	lastSeq uint16
}

func newTrackDecoder(meter *level.Meter) (*trackDecoder, error) {
	decoder, err := opus.NewDecoderWithOutput(sampleRate, channels)
	if err != nil {
		return nil, err
	}
	return &trackDecoder{
		meter:   meter,
		decoder: decoder,
		pcm:     make([]float32, maxPacketSamples),
	}, nil
}

// maxReorder is how far a sequence number may go backwards before it is taken
// for a restart of the sequence instead of a late packet.
const maxReorder = 1000

func (d *trackDecoder) handle(now time.Time, seq uint16, payload []byte) {
	if d.started {
		// The conversion to int16 handles sequence numbers wrapping around.
		switch delta := int(int16(seq - d.lastSeq)); {
		case delta > 1:
			d.meter.AddLost(delta - 1)
		case delta <= 0 && delta > -maxReorder:
			return // duplicate, or late and thus already counted as lost
		}
	}
	d.started = true
	d.lastSeq = seq

	if len(payload) == 0 {
		return // padding only
	}
	n, err := d.decode(payload)
	if err != nil {
		d.meter.AddDecodeError()
		return
	}
	d.meter.AddPacket(now, d.pcm[:n*channels])
}

// decode decodes one packet into d.pcm. The packets come from the network, so
// a bug in the decoder must not take down the measurement of all groups.
func (d *trackDecoder) decode(payload []byte) (n int, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic in decoder: %v", r)
			// The state of the decoder is unknown, start over.
			if fresh, newErr := opus.NewDecoderWithOutput(sampleRate, channels); newErr == nil {
				d.decoder = fresh
			}
		}
	}()
	return d.decoder.DecodeToFloat32(payload, d.pcm)
}
