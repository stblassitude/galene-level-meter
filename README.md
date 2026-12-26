# galene-level-meter

Joins all groups of a [Galene](https://galene.org/) server as a listener,
decodes the audio, and exports the average (RMS) and peak level of every stream
to Prometheus.

The program finds groups through the server's `public-groups.json` and follows
changes to that list. It only requests audio, never video, and only supports
Opus, which is Galene's default audio codec.

## Running

    go run . -url https://audio.c3lingo.org
    curl http://localhost:8080/metrics

Every flag can also be set with an environment variable. Flags take precedence.

| Flag             | Environment            | Default       | Meaning |
|------------------|------------------------|---------------|---------|
| `-url`           | `GALENE_URL`           | (required)    | Base URL of the Galene server |
| `-username`      | `GALENE_USERNAME`      | `level-meter` | Username to join groups with |
|                  | `GALENE_PASSWORD`      |               | Password to join groups with |
| `-groups`        | `GALENE_GROUPS`        |               | Comma-separated groups to join in addition to the public ones |
| `-include`       | `GALENE_INCLUDE`       |               | Only join public groups that match this regular expression |
| `-exclude`       | `GALENE_EXCLUDE`       |               | Do not join public groups that match this regular expression |
| `-window`        | `GALENE_WINDOW`        | `30s`         | Time window for the levels |
| `-poll-interval` | `GALENE_POLL_INTERVAL` | `30s`         | Time between fetches of the group list |
| `-listen`        | `GALENE_LISTEN`        | `:8080`       | Address of the HTTP server |

The HTTP server provides `/metrics` and `/healthz`. The health check only tells
whether the process responds: problems with Galene show up in the metrics.

The meter is a regular client. It appears in the user list of each group, and
adds one to each group's client count.

## Metrics

Per stream, with the labels `group`, `username` (of the sender) and `label`
(`camera`, `screenshare`, ..., or empty for WHIP senders):

| Metric | Meaning |
|--------|---------|
| `galene_audio_rms_dbfs` | Average level over the window |
| `galene_audio_peak_dbfs` | Peak level over the window |
| `galene_audio_energy_total` | Sum of the squares of all samples |
| `galene_audio_samples_total` | Decoded samples, counting each channel |
| `galene_audio_packets_total` | Decoded packets |
| `galene_audio_packets_lost_total` | Packets that were lost or arrived too late |
| `galene_audio_decode_errors_total` | Packets that could not be decoded |
| `galene_audio_last_packet_timestamp_seconds` | When the last packet arrived |

Per group, with the label `group`:

| Metric | Meaning |
|--------|---------|
| `galene_group_connected` | 1 if the meter has joined the group |
| `galene_group_streams` | Streams with audio that are offered in the group |
| `galene_group_disconnects_total` | Lost connections |

`galene_discovery_last_success_timestamp_seconds` tells when the group list was
last fetched.

Things to know about the levels:

- 0 dBFS is a sample value of 1.0. A full-scale sine wave thus has a peak of
  0 dBFS and an RMS level of -3 dBFS.
- Silence is reported as -100 dBFS. So is a stream that stopped sending
  packets; use `galene_audio_packets_total` to tell the two apart.
- Series only exist while there is a stream. To detect a missing stream, use
  `galene_group_streams`.
- Streams with the same group, username and label are measured as one.
- The window should be at least as long as the scrape interval, otherwise
  peaks between scrapes are missed.

### Queries

Average level over any time range, computed exactly from the counters:

    10 * log10(rate(galene_audio_energy_total[5m]) / rate(galene_audio_samples_total[5m]))

Groups without a stream:

    galene_group_streams == 0

Streams that are silent:

    max_over_time(galene_audio_peak_dbfs[2m]) < -60

Streams that do not run in real time. Normal is 1:

    rate(galene_audio_samples_total[1m]) / 96000

## Deployment

The workflow in `.github/workflows/build.yml` tests every push and pull request.
For pushes to `main` and for `v*` tags it also publishes an image for amd64 and
arm64 to `ghcr.io/stblassitude/galene-level-meter`, tagged `latest` (`main`
only), `sha-<commit>`, and with the version for tags.

New packages on ghcr.io are private. After the first build, either make the
package public in its settings on GitHub, or configure an image pull secret.

    kubectl apply -k deploy

This creates a deployment and a service. The pod has the usual
`prometheus.io/scrape` annotations; with the Prometheus Operator, apply
`deploy/servicemonitor.yaml` instead of relying on those. Set the server in
`deploy/deployment.yaml`, and pin the image in `deploy/kustomization.yaml`.

If the groups need a password:

    kubectl create secret generic galene-level-meter --from-literal=password=...

The pod needs outgoing HTTPS to the Galene server, and outgoing UDP for the
media. It needs no incoming connections except for the HTTP port. Run only one
replica, since each one joins all groups.

With 17 groups and 11 streams, it uses about 0.15 CPU cores and 70 MB of memory.
