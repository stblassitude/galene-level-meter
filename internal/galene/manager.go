package galene

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/stblassitude/galene-level-meter/internal/metrics"
)

const (
	minBackoff = time.Second
	maxBackoff = time.Minute
	// stableAfter is how long a connection must last to reset the backoff.
	stableAfter = time.Minute
)

// Config configures a Manager.
type Config struct {
	Server   *url.URL
	Username string
	Password string
	// Groups are joined in addition to the public groups.
	Groups []string
	// Include and Exclude filter the public groups. Nil means no filter.
	Include *regexp.Regexp
	Exclude *regexp.Regexp
	// PollInterval is the time between fetches of the list of public groups.
	PollInterval time.Duration
}

// Manager stays connected to all groups of a server.
type Manager struct {
	config   Config
	registry *metrics.Registry
	http     *http.Client
	api      *webrtc.API
}

// NewManager returns a Manager that reports to registry.
func NewManager(config Config, registry *metrics.Registry) (*Manager, error) {
	api, err := newAPI()
	if err != nil {
		return nil, err
	}
	return &Manager{
		config:   config,
		registry: registry,
		http:     &http.Client{Timeout: 15 * time.Second},
		api:      api,
	}, nil
}

// Run connects to all groups, following changes to the list of public groups,
// until ctx is cancelled.
func (m *Manager) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()

	type runningGroup struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	running := make(map[string]runningGroup)

	start := func(group string) {
		groupCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		running[group] = runningGroup{cancel, done}
		m.registry.AddGroup(group)
		wg.Go(func() {
			defer close(done)
			defer m.registry.RemoveGroup(group)
			m.runGroup(groupCtx, group)
		})
	}

	for _, group := range m.config.Groups {
		if _, ok := running[group]; !ok {
			start(group)
		}
	}

	ticker := time.NewTicker(m.config.PollInterval)
	defer ticker.Stop()
	for {
		public, err := publicGroups(ctx, m.http, m.config.Server)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			// Keep the current connections, which may well be working.
			slog.Error("cannot fetch the group list", "error", err)
		} else {
			m.registry.SetDiscovered(time.Now())
			wanted := m.wantedGroups(public)
			for group, r := range running {
				if !wanted[group] {
					slog.Info("group is gone", "group", group)
					r.cancel()
					<-r.done
					delete(running, group)
				}
			}
			for group := range wanted {
				if _, ok := running[group]; !ok {
					start(group)
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) wantedGroups(public []string) map[string]bool {
	wanted := make(map[string]bool)
	for _, group := range public {
		if m.config.Include != nil && !m.config.Include.MatchString(group) {
			continue
		}
		if m.config.Exclude != nil && m.config.Exclude.MatchString(group) {
			continue
		}
		wanted[group] = true
	}
	for _, group := range m.config.Groups {
		wanted[group] = true
	}
	return wanted
}

// runGroup keeps one group connected until ctx is cancelled.
func (m *Manager) runGroup(ctx context.Context, group string) {
	log := slog.With("group", group)
	backoff := minBackoff
	for {
		started := time.Now()
		err := m.connect(ctx, group, log)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= stableAfter {
			backoff = minBackoff
		}
		// Jitter keeps the groups from reconnecting in lockstep.
		delay := backoff/2 + rand.N(backoff/2)
		log.Warn("disconnected", "error", err, "retry_in", delay.Round(time.Millisecond))
		backoff = min(2*backoff, maxBackoff)

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
