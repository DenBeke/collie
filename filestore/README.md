# File store

An event store in one local file, for one process. No database, and a log you can read:

```go
store, err := filestore.Open("events.ndjson") // creates the file if it does not exist
defer store.Close()
```

The file is newline-delimited JSON, one event per line:

```json
{"seq":1,"recorded_at":"2026-12-22T19:53:30.823741Z","type":"UserSignedUp","tags":[{"key":"username","value":"alice"}],"data":{"username":"alice"}}
{"seq":2,"recorded_at":"2026-12-22T19:53:31.104522Z","type":"UserRenamed","tags":[{"key":"username","value":"alice"},{"key":"username","value":"alicia"}],"data":{"to":"alicia","username":"alice"},"actor":"user:42"}
```

So `grep`, `jq` and `tail -f` work on it. Read it as much as you like, but do not edit it: the store only ever appends, and `Open` refuses a file whose lines are not events numbered 1, 2, 3.

## How it works

- **One file, append-only.** It is the only thing on disk. `actor`, `cause` and `metadata` are written when an event has them.
- **An index in memory.** `Open` reads the whole file and remembers where each event is and which events carry each tag and each type. A read by tag looks the tag up and reads only those lines.
- **One append at a time.** A mutex lets one `Append` check its condition, write its lines and sync them to disk. An event is on disk when `Append` returns, and readable from that moment.
- **One store per file.** `Open` takes a lock on the file and returns `ErrLocked` when another store has it, in this process or another. Two stores on one file would hand out the same sequence numbers. On Windows there is no such lock yet, so there it is up to you.
- **After a crash.** A file that ends in half a line, or in the first events of an append of several (those lines carry `"more":true`), is cut back to its last whole append by the next `Open`. Those events were never confirmed to their writer.
- **Conditions need a type and a tag**, as in the memory and PostgreSQL stores, so that code written against this store runs on those too. `filestore.WithGlobalLock()` takes any condition.
- **`data` is the event's payload as it is**, when that is compact JSON, which is what `NewEvent` produces. Any other payload, such as an encrypted one, is written as `data_base64`. Either way it comes back byte for byte.

## How far it goes

The store is meant for a log of up to a few million events. What grows with the log is the time `Open` takes and the memory of the index. Reads by tag and appends do not slow down.

Measured on a MacBook (M3) with 2 million events of 300 bytes and two tags each, a file of 635 MB:

| | |
|---|---|
| `Open` | 5.5 s |
| Memory for the index | 160 MB |
| Read the 20 events of one tag | 60 µs |
| Read the 200,000 events of one type | 0.6 s |
| Read all events | 5.5 s |
| Append | 246 per second |

Both `Open` and the index grow in step with the log, so ten times the events is roughly ten times the wait and the memory. Many distinct tags make the index bigger than many events with the same tags do.

The append rate is the speed of one disk sync per append, and a sync on macOS is slow. Appends are not batched.

## What is not here

Only the events are stored in a file.

- **Keyed projections and snapshots** work with the ones from the `memory` package: they start empty with the process and catch up from the log.
- **Reactor checkpoints and encryption keys** have to survive a restart, and have no file version yet. The memory versions lose them with the process.
