# AGENTS.md

## What this is

`streamio-otelreceiver` is an OpenTelemetry Collector receiver (Go module
`github.com/AlexAslan/streamio-otelreceiver`) that bulk-loads files and turns each row into a log
record. File reading is done by [streamio](https://github.com/AlexAslan/streamio) (`ConsumeFile`);
this module owns the mapping from rows to `plog.Logs` and the receiver lifecycle. See `README.md`
for the configuration and the mapping rules.

## Layout

- `config.go` — `Config`, its defaults and `Validate`.
- `factory.go` — `NewFactory`, the collector's entry point.
- `receiver.go` — file discovery, polling and reading one file.
- `internal/logmap` — the row to log-record mapping: `Mapper`, `Batch`, the column consumer and
  delivery to the next component.
- `metadata.yaml`, `internal/metadata`, `generated_*_test.go` — the component's metadata and what
  `mdatagen` generates from it (see `CONTRIBUTING.md`); do not edit the generated files.
- `testdata/` — configurations for the config test.
- `e2e/` — integration tests (build tag `integration`): a real collector with the receiver, `batch` and an
  in-process sink, run over files of every format (`make test-integration`).
- `bench/` — a separate module: a throughput comparison with the contrib receivers.
- `builder-config.yaml`, `collector.example.yaml` — an `ocb` manifest and a sample configuration.

## Build / test / lint

```bash
make build       # go build ./...
make test        # go test -race -covermode=atomic -shuffle=on ./...
make lint        # golangci-lint run
make lint-fix    # golangci-lint run --fix
make fmt         # golangci-lint fmt (goimports + gofumpt)
make test-integration  # a real collector over files, in every format (-tags=integration)
make licenses-check
```

Run `make fmt` and `make lint` before considering a change done. `.golangci.yml` is the same strict
set streamio uses.

## Conventions to preserve

- **Types survive the mapping.** A column keeps its type (bool, int, double, string, map, list) on
  the log record; dates and timestamps that are not the event time become text. Don't stringify
  everything.
- **Errors over silent coercion.** An unreadable row or a refused batch is reported, not dropped. The
  one deliberate leniency is a timestamp, trace id or span id that doesn't parse: that field is
  left unset and the rest of the row is kept.
- **Rows aliasing decoder buffers.** `record.Record` values from streamio are valid only until
  `Consume` returns, so everything is copied into `pdata` before returning. Never keep a `record`
  value, or a `[]byte` from one, past that point.
- **Every consumer call is concurrent.** streamio runs several decode workers per file, each calling
  the consumer; the next collector component must be safe to call from many goroutines, and the
  receiver's own shared state is behind a mutex.
- **Start must not block.** Reading runs on its own goroutine with its own context; `Shutdown`
  cancels it and waits.
- **Imports:** standard library, third-party, then this module, last.
- **Tests** are `_test.go` files using testify, named `*_internal_test.go` when they exercise
  unexported identifiers. Use the collector's `consumertest` and `receivertest` helpers rather than
  hand-rolled fakes, and write real files into `t.TempDir()`.

## Doc comments

Every exported identifier's godoc comment starts with the identifier's own name and is **1 to 2
sentences of plain language**. A non-obvious *why* goes in a regular `//` comment after it, or in
`README.md` if it grows past a short paragraph. This applies to godoc blocks only, not to
`//nolint:x // reason` directives or comments on unexported identifiers.

## Dependencies

streamio is pinned in `go.mod` to a released version; bump it deliberately and re-run the tests,
since the receiver relies on `ConsumeFile`, `WithInputFormat`, `WithCSVHasHeader`,
`WithMaxRowErrors`, `WithBatchSize` and `WithParallelWorkers`. The OpenTelemetry modules are kept
on matching versions (`go.opentelemetry.io/collector/...`); Dependabot proposes the updates.

## PR / commit notes

- Never include the Claude Code session link in PR descriptions (per global user preference).
- Commit messages: a short imperative summary line, `type(scope): summary`, details in the body.
