// Command galene-level-meter joins all groups of a Galene server, measures the
// audio level of every stream, and exports the levels to Prometheus.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/stblassitude/galene-level-meter/internal/galene"
	"github.com/stblassitude/galene-level-meter/internal/metrics"
)

const envPrefix = "GALENE_"

type config struct {
	listen string
	window time.Duration
	galene galene.Config
}

// parseConfig reads the configuration from the command line. Each flag can also
// be set with an environment variable: -poll-interval is GALENE_POLL_INTERVAL.
func parseConfig(args []string, getenv func(string) string) (*config, error) {
	flags := flag.NewFlagSet("galene-level-meter", flag.ContinueOnError)
	var (
		cfg    config
		server = flags.String("url", "", "base URL of the Galene server (required)")
		groups = flags.String("groups", "", "comma-separated groups to join in addition to the public ones")
		incl   = flags.String("include", "", "only join public groups that match this regular expression")
		excl   = flags.String("exclude", "", "do not join public groups that match this regular expression")
	)
	flags.StringVar(&cfg.listen, "listen", ":8080", "address for the HTTP server")
	flags.DurationVar(&cfg.window, "window", 30*time.Second, "time window for the average and peak levels")
	flags.StringVar(&cfg.galene.Username, "username", "level-meter", "username to join groups with")
	flags.DurationVar(&cfg.galene.PollInterval, "poll-interval", 30*time.Second, "time between fetches of the group list")

	var envErr error
	flags.VisitAll(func(f *flag.Flag) {
		name := envPrefix + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := getenv(name); v != "" {
			if err := f.Value.Set(v); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s: %w", name, err))
			}
		}
	})
	if envErr != nil {
		return nil, envErr
	}
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	// Not a flag, since command lines are visible to other processes.
	cfg.galene.Password = getenv(envPrefix + "PASSWORD")

	u, err := url.Parse(*server)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("url must be set to an http or https URL")
	}
	cfg.galene.Server = u
	if cfg.window < time.Second {
		return nil, errors.New("window must be at least 1s")
	}
	if cfg.galene.PollInterval < time.Second {
		return nil, errors.New("poll-interval must be at least 1s")
	}
	for group := range strings.SplitSeq(*groups, ",") {
		if group = strings.TrimSpace(group); group != "" {
			cfg.galene.Groups = append(cfg.galene.Groups, group)
		}
	}
	if *incl != "" {
		if cfg.galene.Include, err = regexp.Compile(*incl); err != nil {
			return nil, fmt.Errorf("include: %w", err)
		}
	}
	if *excl != "" {
		if cfg.galene.Exclude, err = regexp.Compile(*excl); err != nil {
			return nil, fmt.Errorf("exclude: %w", err)
		}
	}
	return &cfg, nil
}

func run(ctx context.Context, cfg *config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	levels := metrics.NewRegistry(cfg.window)
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		levels,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	manager, err := galene.NewManager(cfg.galene, levels)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	server := &http.Server{
		Addr:              cfg.listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.ListenAndServe()
		cancel()
	}()

	slog.Info("starting", "server", cfg.galene.Server.Redacted(), "listen", cfg.listen, "window", cfg.window)
	manager.Run(ctx)

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	_ = server.Shutdown(shutdownCtx)
	if err := <-serverErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		slog.Error("terminating", "error", err)
		os.Exit(1)
	}
}
