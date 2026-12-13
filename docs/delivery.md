# Delivery: what to expect

## Back-pressure and errors

The receiver calls the next component directly and waits for it. A slow next component slows the
read; it does not queue rows in the receiver.

```mermaid
flowchart TD
    batch["a batch of rows is ready"] --> send["next.ConsumeLogs(batch)"]
    send --> r{"Result"}
    r -- "accepted" --> more["read the next batch"]
    r -- "error" --> stop["streamio stops reading this file<br/>and the error is logged"]
    stop --> wait["file is not marked done"]
    wait --> poll{"poll_interval > 0?"}
    poll -- "yes" --> again["read again on the next poll"]
    poll -- "no" --> never["not read again until restart"]
```

## What is and is not promised

| Topic | Behavior |
|---|---|
| Order | Not kept within a file; rows arrive from several workers. Files are read one after another, in path order. |
| Completeness | Every row of a file is delivered unless the file fails part way. |
| Duplicates | Possible. A file that fails after delivering some rows is read again from the start on the next poll. |
| Restart | The record of what was read is in memory. After a restart every matching file is read again. |
| Changed files | A file whose size or modification time changed is read again in full. |
| Rows that cannot be read | With `max_row_errors` above `0` they are skipped and counted (record path); at `0` the file fails on the first one. |
| Shutdown | The batch in flight is delivered, then reading stops. What was read is only remembered in memory, so an interrupted file is read again after the next start. |

```mermaid
stateDiagram-v2
    direction LR
    [*] --> NotRead
    NotRead --> Delivered: all rows accepted
    NotRead --> Partial: error part way
    Partial --> Delivered: retried on a later poll
    Delivered --> NotRead: size or mtime changed
    Delivered --> NotRead: collector restarted
```

## Making it safe to repeat

Because a retry or restart can deliver a row twice, give rows a stable identity if the destination
needs to de-duplicate: leave an id column among the attributes (it is, unless it fills a role) and de-duplicate on it downstream.

## Not provided

- No on-disk checkpointing; use the `filelog` receiver with a storage extension for tailing files that
  grow.
- No ordering guarantee.
- No metrics or traces; every row becomes a log record.
