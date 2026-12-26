package galene

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/stblassitude/galene-level-meter/internal/metrics"
)

const (
	protocolVersion = "2"
	writeTimeout    = 10 * time.Second
	pingInterval    = 20 * time.Second
	// readTimeout must exceed pingInterval, since the replies to our pings
	// are what keeps an idle connection alive.
	readTimeout = 60 * time.Second
	// maxMessageSize bounds the size of a single WebSocket message.
	maxMessageSize = 4 << 20
	// maxEarlyCandidates bounds the candidates kept for unknown streams.
	maxEarlyCandidates = 256
)

// message is the format of all messages of the Galene protocol.
type message struct {
	Type             string                   `json:"type"`
	Version          []string                 `json:"version,omitempty"`
	Kind             string                   `json:"kind,omitempty"`
	Error            string                   `json:"error,omitempty"`
	ID               string                   `json:"id,omitempty"`
	Replace          string                   `json:"replace,omitempty"`
	Username         *string                  `json:"username,omitempty"`
	Password         string                   `json:"password,omitempty"`
	Group            string                   `json:"group,omitempty"`
	Value            any                      `json:"value,omitempty"`
	SDP              string                   `json:"sdp,omitempty"`
	Candidate        *webrtc.ICECandidateInit `json:"candidate,omitempty"`
	Label            string                   `json:"label,omitempty"`
	Request          map[string][]string      `json:"request,omitempty"`
	RTCConfiguration *webrtc.Configuration    `json:"rtcConfiguration,omitempty"`
}

// newAPI returns a WebRTC API that only supports Opus.
func newAPI() (*webrtc.API, error) {
	media := &webrtc.MediaEngine{}
	err := media.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1;stereo=1;sprop-stereo=1",
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio)
	if err != nil {
		return nil, err
	}
	// The server relies on receiver reports to estimate the link quality.
	interceptors := &interceptor.Registry{}
	if err := webrtc.ConfigureRTCPReports(interceptors); err != nil {
		return nil, err
	}
	settings := webrtc.SettingEngine{}
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	return webrtc.NewAPI(
		webrtc.WithMediaEngine(media),
		webrtc.WithInterceptorRegistry(interceptors),
		webrtc.WithSettingEngine(settings),
	), nil
}

// client is one connection to one group. All fields except those used by send
// are only accessed by the goroutine that reads messages.
type client struct {
	group    string
	username string
	password string
	registry *metrics.Registry
	api      *webrtc.API
	log      *slog.Logger

	writeMu sync.Mutex
	ws      *websocket.Conn

	rtcConfig webrtc.Configuration
	streams   map[string]*stream
	// early holds candidates for streams that are not known yet: the server
	// may send the first candidates before the offer.
	early      map[string][]webrtc.ICECandidateInit
	earlyCount int
}

// connect joins a group and measures its streams until the connection fails or
// ctx is cancelled. It never returns nil.
func (m *Manager) connect(ctx context.Context, group string, log *slog.Logger) error {
	url, err := endpoint(ctx, m.http, m.config.Server, group)
	if err != nil {
		return err
	}
	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		Proxy:            websocket.DefaultDialer.Proxy,
	}
	ws, _, err := dialer.DialContext(ctx, url, nil)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", url, err)
	}
	defer ws.Close()
	ws.SetReadLimit(maxMessageSize)

	c := &client{
		group:    group,
		username: m.config.Username,
		password: m.config.Password,
		registry: m.registry,
		api:      m.api,
		log:      log,
		ws:       ws,
		streams:  make(map[string]*stream),
		early:    make(map[string][]webrtc.ICECandidateInit),
	}
	defer c.shutdown()

	// Closing the WebSocket is the only way to interrupt a blocked read.
	stop := context.AfterFunc(ctx, func() {
		_ = ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(time.Second))
		ws.Close()
	})
	defer stop()

	pingDone := make(chan struct{})
	defer close(pingDone)
	go c.ping(pingDone)

	return c.run()
}

func (c *client) run() error {
	if err := c.send(message{
		Type:    "handshake",
		Version: []string{protocolVersion},
		ID:      rand.Text(),
	}); err != nil {
		return err
	}
	if err := c.send(message{
		Type:     "join",
		Kind:     "join",
		Group:    c.group,
		Username: &c.username,
		Password: c.password,
	}); err != nil {
		return err
	}

	for {
		if err := c.ws.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return err
		}
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		// Look at the type first: messages that are of no interest may use
		// fields in ways that do not match the message struct.
		var header struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(data, &header); err != nil {
			return fmt.Errorf("parse message: %w", err)
		}
		switch header.Type {
		case "handshake", "ping", "joined", "offer", "ice", "close", "usermessage":
		default:
			continue
		}
		var msg message
		if err := json.Unmarshal(data, &msg); err != nil {
			return fmt.Errorf("parse %s message: %w", header.Type, err)
		}
		if err := c.handle(msg); err != nil {
			return err
		}
	}
}

// handle processes a message. An error terminates the connection.
func (c *client) handle(msg message) error {
	switch msg.Type {
	case "handshake":
		for _, v := range msg.Version {
			if v == protocolVersion {
				return nil
			}
		}
		return fmt.Errorf("unsupported protocol versions %q", msg.Version)
	case "ping":
		return c.send(message{Type: "pong"})
	case "joined":
		return c.handleJoined(msg)
	case "offer":
		if err := c.handleOffer(msg); err != nil {
			// Keep measuring the other streams of the group.
			c.log.Error("cannot receive stream", "stream", msg.ID, "error", err)
			c.closeStream(msg.ID)
			return c.send(message{Type: "abort", ID: msg.ID})
		}
	case "ice":
		c.handleCandidate(msg)
	case "close":
		c.closeStream(msg.ID)
	case "usermessage":
		switch msg.Kind {
		case "error", "warning", "kicked":
			c.log.Warn("message from server", "kind", msg.Kind, "message", msg.Value)
		}
	}
	return nil
}

func (c *client) handleJoined(msg message) error {
	switch msg.Kind {
	case "join", "change":
		if msg.RTCConfiguration != nil {
			c.rtcConfig = *msg.RTCConfiguration
		}
		if msg.Kind == "change" {
			return nil
		}
		c.log.Info("joined")
		c.registry.SetConnected(c.group, true)
		return c.send(message{
			Type:    "request",
			Request: map[string][]string{"": {"audio"}},
		})
	case "fail":
		return fmt.Errorf("cannot join: %v %s", msg.Value, msg.Error)
	case "leave":
		return errors.New("removed from the group by the server")
	default:
		return fmt.Errorf("cannot join: server replied %q %v", msg.Kind, msg.Value)
	}
}

func (c *client) handleOffer(msg message) error {
	if msg.Replace != "" && msg.Replace != msg.ID {
		c.closeStream(msg.Replace)
	}

	s := c.streams[msg.ID]
	if s == nil {
		username := ""
		if msg.Username != nil {
			username = *msg.Username
		}
		var err error
		s, err = c.newStream(msg.ID, username, msg.Label)
		if err != nil {
			return err
		}
		c.streams[msg.ID] = s
		c.updateStreamCount()
	}

	if err := s.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  msg.SDP,
	}); err != nil {
		return fmt.Errorf("set remote description: %w", err)
	}
	for _, candidate := range c.early[msg.ID] {
		s.addCandidate(candidate)
	}
	c.dropEarly(msg.ID)

	answer, err := s.pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("create answer: %w", err)
	}
	if err := s.pc.SetLocalDescription(answer); err != nil {
		return fmt.Errorf("set local description: %w", err)
	}
	return c.send(message{Type: "answer", ID: msg.ID, SDP: s.pc.LocalDescription().SDP})
}

func (c *client) handleCandidate(msg message) {
	if msg.Candidate == nil {
		return
	}
	if s := c.streams[msg.ID]; s != nil {
		s.addCandidate(*msg.Candidate)
	} else if c.earlyCount < maxEarlyCandidates {
		c.early[msg.ID] = append(c.early[msg.ID], *msg.Candidate)
		c.earlyCount++
	}
}

func (c *client) dropEarly(id string) {
	c.earlyCount -= len(c.early[id])
	delete(c.early, id)
}

func (c *client) closeStream(id string) {
	c.dropEarly(id)
	if s := c.streams[id]; s != nil {
		delete(c.streams, id)
		s.close()
		c.updateStreamCount()
	}
}

func (c *client) updateStreamCount() {
	c.registry.SetStreams(c.group, len(c.streams))
}

func (c *client) shutdown() {
	c.registry.SetConnected(c.group, false)
	for _, s := range c.streams {
		s.close()
	}
	clear(c.streams)
	c.updateStreamCount()
}

func (c *client) ping(done <-chan struct{}) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			if c.send(message{Type: "ping"}) != nil {
				return // the reader notices as well
			}
		}
	}
}

// send writes a message. It is safe for concurrent use.
func (c *client) send(msg message) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.ws.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	if err := c.ws.WriteJSON(msg); err != nil {
		return fmt.Errorf("send %s: %w", msg.Type, err)
	}
	return nil
}
