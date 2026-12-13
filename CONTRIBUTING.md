# Contributing to streamio-otelreceiver

Thanks for your interest! Bug reports, fixes, docs and well-scoped features are all welcome.

## Before you start

- For anything beyond a small fix, please open an issue first so we can agree on the approach.
- Read the [README](README.md): it describes the configuration and exactly how a row becomes a log
  record.
- Security issues: do **not** open a public issue; see [SECURITY.md](SECURITY.md).

## Development

Requires Go (see `go.mod`) and [golangci-lint](https://golangci-lint.run).

```bash
make build   # compile
make test    # race detector, shuffled
make fmt     # goimports + gofumpt
make lint    # strict golangci-lint set
```

Run `make fmt lint test` before opening a PR; CI runs the same checks.

## Conventions

- **Types survive the mapping:** keep a column's type on the log record rather than stringifying it.
- **Errors over silent coercion:** report unreadable rows and refused batches instead of dropping them.
- **Copy out of decoder buffers:** streamio's records are valid only until `Consume` returns.
- **Doc comments:** every exported identifier's godoc starts with its name and is 1-2 plain
  sentences. Put non-obvious *why* in a regular `//` comment, or in the README.
- **Imports:** stdlib, third-party, then this module, last.
- **Tests:** `_test.go` with testify and the collector's `consumertest`/`receivertest`. Include a
  test for every behavior change.

## Regenerating the component metadata

`internal/metadata`, `generated_*_test.go` and the status table at the top of the README come from
`metadata.yaml`. Run `mdatagen` at the collector version in `go.mod`, from a directory named
`streamiofilereceiver` (it takes the package name from the directory, and this repository's name is
not a valid Go identifier):

```sh
mkdir /tmp/mdatagen && (cd /tmp/mdatagen && go mod init tools && go get -tool go.opentelemetry.io/collector/cmd/mdatagen@v0.167.0)
ln -s "$PWD" /tmp/streamiofilereceiver
(cd /tmp/streamiofilereceiver && go tool -modfile=/tmp/mdatagen/go.mod mdatagen metadata.yaml)
```

## Pull requests

1. Fork and branch from `main`.
2. Keep PRs focused; one logical change each.
3. Fill in the PR template and make sure CI is green.
4. A maintainer will review; please be patient and responsive to feedback.

Commit messages: short imperative summary line, details in the body if needed.

## License

By contributing you agree that your contributions are licensed under the [MIT License](LICENSE).
