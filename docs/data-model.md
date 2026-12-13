# Data model: from a row to a log record

## Columns to fields

Each column of a row ends up in exactly one place, decided by `fields.*` in the configuration.

```mermaid
flowchart LR
    subgraph row["One row"]
        c1["fields.timestamp column"]
        c2["fields.severity column"]
        c3["fields.body column"]
        c4["fields.trace_id / span_id columns"]
        c5["fields.resource columns"]
        c6["every other column"]
    end
    subgraph lr["Log record"]
        ts["Timestamp"]
        sev["SeverityText + SeverityNumber"]
        body["Body"]
        ids["TraceID / SpanID"]
        attrs["Attributes"]
    end
    subgraph res["Resource"]
        rattrs["Resource attributes"]
    end
    now(["time the row was read"]) --> obs["ObservedTimestamp"]
    file(["the file's path"]) --> rpath["log.file.path"]

    c1 --> ts
    c2 --> sev
    c3 --> body
    c4 --> ids
    c5 --> rattrs
    c6 -- "fields.unmapped = attributes (default)" --> attrs
    c6 -. "fields.unmapped = body (then fields.body must be unset)" .-> body
    obs --- lr
    rpath --- res
```

- A column that fills a role is not repeated as an attribute.
- A null value is left out entirely, wherever it would have gone.
- With `fields.unmapped: body` the other columns become a map in the body. That body is then not
  available to `fields.body`, so setting both is rejected when the configuration is validated.
- Resource columns go **only** on the resource, not on the record.

## What the output looks like

```mermaid
erDiagram
    ResourceLogs ||--|| Resource : has
    ResourceLogs ||--|{ ScopeLogs : has
    ScopeLogs ||--|{ LogRecord : holds
    Resource {
        string log_file_path "the file read"
        map resource_attributes "from config, on every resource"
        any resource_field_columns "one per fields.resource column"
    }
    ScopeLogs {
        string scope_name "streamio"
    }
    LogRecord {
        timestamp Timestamp "fields.timestamp"
        timestamp ObservedTimestamp "when the row was read"
        string SeverityText "fields.severity as written"
        int SeverityNumber "from the name, else 0"
        any Body "fields.body, or a map of the rest"
        bytes TraceID "16 bytes, if valid hex"
        bytes SpanID "8 bytes, if valid hex"
        map Attributes "every other column"
    }
```

A batch of `batch_size` rows becomes **one** `plog.Logs`. Rows with different values in the
`fields.resource` columns land under different `ResourceLogs` within it:

```mermaid
flowchart TB
    logs["plog.Logs (one batch of rows)"]
    logs --> a["ResourceLogs<br/>service=api"]
    logs --> b["ResourceLogs<br/>service=web"]
    a --> a1["ScopeLogs: streamio"] --> a2["LogRecord · LogRecord · LogRecord"]
    b --> b1["ScopeLogs: streamio"] --> b2["LogRecord · LogRecord"]
```

A column with many distinct values in `fields.resource` means many small resources per batch, which
is slower and is rarely what you want. Use it for things like service or host.

## The timestamp

```mermaid
flowchart TD
    v([value of fields.timestamp]) --> kind{"What is it?"}
    kind -- "Parquet / Arrow timestamp or date" --> native["Used as is,<br/>millis · micros · nanos · days"]
    kind -- "integer or float" --> num{"fields.timestamp_format"}
    kind -- "text" --> txt{"fields.timestamp_format"}
    kind -- "null, bool, map, list" --> unset

    num -- "unix_s / unix_ms / unix_us / unix_ns" --> unit["That unit"]
    num -- "auto" --> guess["Guess the unit from the size:<br/>under 1e11 seconds · 1e14 millis · 1e17 micros · else nanos"]

    txt -- "unix_*" --> parse["Parse the text as a number,<br/>then that unit"]
    txt -- "auto" --> rfc{"RFC 3339?"}
    rfc -- "yes" --> set
    rfc -- "no, but a number" --> guess
    rfc -- "no" --> unset
    txt -- "rfc3339" --> rfc2{"RFC 3339?"}
    rfc2 -- "yes" --> set
    rfc2 -- "no" --> unset
    txt -- "a Go layout" --> lay{"Matches the layout?"}
    lay -- "yes" --> set
    lay -- "no" --> unset

    native --> set([Timestamp set])
    unit --> set
    guess --> set
    parse --> set
    unset([Timestamp left at zero<br/>ObservedTimestamp is still set])
```

Text digits count as a number under `auto` because CSV and TSV have no numeric type: every value is
text. A negative result is never used. When the time cannot be read the record is **still
delivered**, with a zero `Timestamp`.

## Severity

`SeverityText` is the column's text exactly as written. `SeverityNumber` comes from the name,
ignoring case:

| Name | SeverityNumber |
|---|---|
| `trace` | `TRACE` (1) |
| `debug` | `DEBUG` (5) |
| `info`, `information` | `INFO` (9) |
| `notice` | `INFO2` (10) |
| `warn`, `warning` | `WARN` (13) |
| `error`, `err` | `ERROR` (17) |
| `critical`, `crit` | `ERROR2` (18) |
| `fatal`, `panic`, `emerg` | `FATAL` (21) |
| anything else | `UNSPECIFIED` (0), with the text kept |

## Value types

| Source value | Becomes | Note |
|---|---|---|
| boolean | bool | |
| integer | int | Unsigned values above the int64 range become a string. |
| float | double | A 32-bit float keeps its short form (`0.1`, not `0.10000000149011612`). |
| text or bytes | string | |
| date, timestamp (not the event time) | string | OpenTelemetry values have no time type, so these become their text. |
| nested map (Parquet struct/map, JSON object) | map | Null entries are dropped. |
| nested list | slice | |
| null | (left out) | |

CSV and TSV values are all text, so a number in a CSV file is a **string** attribute. NDJSON, Parquet
and Arrow keep their types.

## Trace and span ids

`fields.trace_id` and `fields.span_id` must be hex text: 32 characters for a trace, 16 for a span.
Anything else leaves the field empty and the record is still delivered.
