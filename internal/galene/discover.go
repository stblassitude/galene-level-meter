// Package galene implements a receive-only client for the Galene
// videoconference server. See galene-protocol.md in the Galene sources.
package galene

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

const maxResponseSize = 4 << 20

// groupStatus is an entry of public-groups.json, and the contents of a group's
// .status file.
type groupStatus struct {
	Name     string `json:"name"`
	Location string `json:"location"`
	Endpoint string `json:"endpoint"`
}

func getJSON(ctx context.Context, client *http.Client, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseSize)).Decode(v); err != nil {
		return fmt.Errorf("GET %s: %w", url, err)
	}
	return nil
}

// publicGroups returns the names of the server's public groups.
func publicGroups(ctx context.Context, client *http.Client, server *url.URL) ([]string, error) {
	var groups []groupStatus
	if err := getJSON(ctx, client, server.JoinPath("public-groups.json").String(), &groups); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(groups))
	for _, g := range groups {
		if g.Name != "" {
			names = append(names, g.Name)
		}
	}
	return names, nil
}

// endpoint returns the URL of the WebSocket to use for a group.
func endpoint(ctx context.Context, client *http.Client, server *url.URL, group string) (string, error) {
	var status groupStatus
	statusURL := server.JoinPath("group", group, ".status").String()
	if err := getJSON(ctx, client, statusURL, &status); err != nil {
		return "", err
	}
	if status.Endpoint == "" {
		return "", fmt.Errorf("GET %s: no endpoint in group status", statusURL)
	}
	return status.Endpoint, nil
}
