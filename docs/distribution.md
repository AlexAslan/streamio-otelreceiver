# Getting a collector with the receiver

A release gives you three ways to run the receiver. All three contain the same `otelcol-streamio`
collector: the receiver plus the `debug` and `otlp` exporters, built with
[`ocb`](https://opentelemetry.io/docs/collector/custom-collector/) from `builder-config.yaml`.

| You want | Use |
|---|---|
| To try it, or run it on a host | A [release archive](#release-archives). |
| To run it in containers or Kubernetes | The [container image](#container-image). |
| Other exporters or processors, or your own collector | [Add the receiver to your own build](#building-your-own). |

## Release archives

Each release has `otelcol-streamio_<version>_<os>_<arch>` archives for Linux, macOS and Windows on
amd64 and arm64 (`.tar.gz`, or `.zip` on Windows), plus `checksums.txt`. An archive holds the binary,
`LICENSE` and `collector.example.yaml`.

```sh
tar -xzf otelcol-streamio_v0.0.4_linux_amd64.tar.gz
./otelcol-streamio_v0.0.4_linux_amd64/otelcol-streamio --config collector.yaml
```

## Container image

`ghcr.io/alexaslan/streamio-otelreceiver` is published with each release for linux/amd64 and
linux/arm64. It is a distroless image that runs as a non-root user (65532), and it holds the same
binaries as the archives.

| Tag | Points at |
|---|---|
| `vX.Y.Z` | That release. |
| `latest` | The newest plain `vX.Y.Z` release. |

The collector reads `/etc/otelcol/config.yaml` by default. Mount your config there, and mount the
files the receiver should read at the paths `include` names:

```sh
docker run --rm \
  -v "$PWD/collector.yaml:/etc/otelcol/config.yaml:ro" \
  -v "$PWD/data:/data:ro" \
  ghcr.io/alexaslan/streamio-otelreceiver:v0.0.4
```

with `include: [/data/*.parquet]` in the config. The files must be readable by user 65532. The image has
no shell, so to see what is in it, run `--help`, or `components` to list the receivers and exporters.

## Verifying a download

Every archive and the image have a build provenance attestation, which says which workflow run built
them from which commit.

```sh
gh attestation verify otelcol-streamio_v0.0.4_linux_amd64.tar.gz --repo AlexAslan/streamio-otelreceiver
gh attestation verify oci://ghcr.io/alexaslan/streamio-otelreceiver:v0.0.4 --repo AlexAslan/streamio-otelreceiver
```

`checksums.txt` has the SHA-256 of each archive (`sha256sum -c checksums.txt`).

## Building your own

To get other components, add the receiver to your own `ocb` manifest:

```yaml
receivers:
  - gomod: github.com/AlexAslan/streamio-otelreceiver v0.0.5
    import: github.com/AlexAslan/streamio-otelreceiver
    name: streamiofilereceiver
```

The `import` and `name` lines are needed: the module path ends in `streamio-otelreceiver`, which is not a
valid Go package name. To build the collector in this repository instead:

```sh
go install go.opentelemetry.io/collector/cmd/builder@v0.167.0
builder --config builder-config.yaml
./dist/otelcol-streamio --config collector.yaml
```

## What the prebuilt collector contains

The archives and the image are built from `builder-config.yaml`:

| Kind | Components |
|---|---|
| Receiver | `streamiofile` |
| Exporters | `debug`, `nop`, `otlp`, `otlphttp`, `file`, `clickhouse`, `elasticsearch`, `opensearch` |
| Processors | `batch`, `memory_limiter`, `transform` |
| Extensions | `basicauth`, `pprof` |

## Using other exporters

The receiver only produces logs and hands them to the next component in the pipeline, so any exporter
that accepts logs works with it. If the one you need is not in the table above, copy
`builder-config.yaml`, add it, and build:

```yaml
exporters:
  - gomod: github.com/open-telemetry/opentelemetry-collector-contrib/exporter/lokiexporter v0.167.0
```

Keep the component versions in step with the collector version in the manifest, and check that a
component's module has a release at that version: some contrib components, such as `transformprocessor`,
use their own v1 versioning.

The receiver can read faster than most backends accept data, so put `memory_limiter` first and `batch`
last, and give the exporter a sending queue and retries:

```yaml
receivers:
  streamiofile:
    # ...
processors:
  memory_limiter:
    check_interval: 1s
    limit_percentage: 80
  batch: {}
exporters:
  elasticsearch:
    endpoint: https://es.example.com:9200
    sending_queue:
      enabled: true
service:
  pipelines:
    logs:
      receivers: [streamiofile]
      processors: [memory_limiter, batch]
      exporters: [elasticsearch]
```

## How a release is made

Pushing a `v*` tag runs `.github/workflows/release.yml`. The collector is built from the tagged source
(not fetched from the module proxy), so the binaries are exactly that commit.

```mermaid
flowchart LR
    tag["push tag vX.Y.Z"] --> build["build with ocb<br/>6 platforms"]
    build --> archives["archives"]
    build --> image["container image<br/>linux/amd64 + arm64"]
    archives --> sums["checksums.txt<br/>+ attestation"] --> release["GitHub release"]
    image --> push["ghcr.io<br/>+ attestation"]
```

CI builds the same manifest on every pull request, so a change that breaks the build is caught before a
release.
