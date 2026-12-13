# Receiver comparison

A separate module, so the contrib receivers' dependencies stay out of the receiver itself. It loads
the same 500,000 rows (10 columns) into a consumer that only counts, through:

- `streamio/parquet` and `streamio/ndjson`: this receiver.
- `filelog/ndjson`: contrib `filelogreceiver` with a `json_parser` operator for time and severity.
- `otlpjsonfile/otlpjson`: contrib `otlpjsonfilereceiver` on OTLP JSON lines of 250 records, as the
  file exporter writes them.

```sh
cd bench && go test -run xxx -bench Compare -benchtime=1x -count=3 ./...
```

Read the numbers with these differences in mind:

- `filelog` reads lines and parses JSON into attributes; the body stays the raw line. It reads one file on
  one goroutine, and was given a 10 ms poll interval so its default 200 ms poll does not dominate.
- `otlpjsonfile` reads rows already in log-record shape, so it does no column mapping.
- This receiver reads one file with several workers, so it uses more CPU for less wall time.
- Each run includes startup and shutdown, and the consumer does no work, so an exporter would dilute all of them.
