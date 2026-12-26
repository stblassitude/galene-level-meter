package main

import (
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	env := map[string]string{
		"GALENE_URL":      "https://galene.example.org",
		"GALENE_GROUPS":   "a, b/c,",
		"GALENE_WINDOW":   "10s",
		"GALENE_PASSWORD": "secret",
	}
	cfg, err := parseConfig([]string{"-window", "20s"}, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.window != 20*time.Second {
		t.Errorf("window = %v, flags must override the environment", cfg.window)
	}
	if g := cfg.galene.Groups; len(g) != 2 || g[0] != "a" || g[1] != "b/c" {
		t.Errorf("groups = %q", g)
	}
	if cfg.galene.Password != "secret" {
		t.Error("password not set")
	}
}

func TestParseConfigErrors(t *testing.T) {
	for name, args := range map[string][]string{
		"no url":     {},
		"bad url":    {"-url", "example.org"},
		"bad window": {"-url", "https://example.org", "-window", "0s"},
		"bad regexp": {"-url", "https://example.org", "-include", "("},
	} {
		if _, err := parseConfig(args, func(string) string { return "" }); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
