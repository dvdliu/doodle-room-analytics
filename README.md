# Doodle Room Analytics

A streaming ETL pipeline built from scratch in Java. It has a log broker modeled on
[Kafka](https://kafka.apache.org/) and, coming next, a stream processor modeled on
[Flink](https://flink.apache.org/). The data comes from live
[Doodle Room](https://github.com/dvdliu/Doodle-Room) Pictionary games, and the pipeline turns
it into game analytics like which words are hardest and how fast people guess.

The full plan and the roadmap are in [DESIGN.md](DESIGN.md).

## Modules

The platform and the one app built on it live in separate Maven modules. Only
`doodle-analytics` knows anything about games.

| Module | What's in it | Depends on |
| --- | --- | --- |
| [`client`](client) | the wire protocol, plus the producer, consumer, and admin client | nothing but the JDK |
| [`broker`](broker) | the Kafka-like broker, with storage, request handling, and the TCP server | `client`, for the protocol |
| `stream` | the Flink-like engine, coming in milestone 3 | `client` |
| [`doodle-analytics`](doodle-analytics) | the ingest gateway and its event schema, and later the jobs and dashboard | `client`, Gson |

The broker depends on the client module because that's where the protocol lives. Kafka is split
the same way, with its broker depending on its clients module.

## Status

| Part | State |
| --- | --- |
| Broker with segmented logs, offset index, crash recovery, retention, consumer offsets, long poll | done |
| Java producer, consumer, and admin client | done |
| HTTP ingest gateway with envelope checks and dead letters | done |
| Doodle Room event publisher, in the Doodle-Room repo | done |
| AI player telemetry, in the doodle-room-ai-player repo | done |
| Load generator with bad, duplicate, and late events | done |
| Stream engine with windows, watermarks, and checkpointing | next |
| Analytics jobs and dashboard | planned |
| Benchmarks against real Kafka and Flink | planned |

## The broker

```
 producer ──PRODUCE──▶ ┌──────────────── broker ────────────────┐ ◀──FETCH (long poll)── consumer
                       │  game-events-0/  00000000000000000000.log │
                       │                  00000000000000000000.index│
                       │                  00000000000000004821.log  │ ◀── segments roll at a size limit
                       │  game-events-1/  ...                        │
                       │  __consumer_offsets-0/  committed offsets   │
                       └───────────────────────────────────────────┘
```

Paths are under `broker/src/main/java/com/ministream/` unless they start with `client/`.

| Layer | File | What it does |
| --- | --- | --- |
| Record format | `storage/LogRecord.java` | Encodes one record with its offset, length, CRC32C, timestamp, key, and value |
| Offset index | `storage/OffsetIndex.java` | Sparse map from offsets to file positions, about one entry per 4 KB |
| Segment | `storage/LogSegment.java` | One `.log` file plus its index. Appends, reads, and crash recovery |
| Partition log | `storage/PartitionLog.java` | The ordered segments of a partition. Rolling, retention, and reads that span segments |
| Topics | `broker/TopicManager.java` | Creates topics and reloads them from the data directory on startup |
| Offsets | `broker/OffsetStore.java` | Consumer group offsets, stored in the internal `__consumer_offsets` topic |
| Request handling | `broker/Broker.java` | Decodes each request, runs it, and encodes the response. Long poll fetch lives here |
| Network | `broker/BrokerServer.java` | TCP server with one thread per connection |
| Protocol | `client/.../protocol/*.java` | API keys, error codes, and framing shared by the broker and the client |
| Client | `client/.../client/*.java` | Batching producer, consumer with committed offsets, and an admin client |

### Design choices

**Offsets are positions in a file, not rows in a table.** Each partition is an append-only log,
so a consumer's whole state is one number. Reading is a sequential file read, and many
consumers can read the same data at their own pace without the broker tracking who has seen what.

**The index is sparse.** Indexing every record would make the index as big as a large part of
the log. With one entry about every 4 KB, the whole index fits in memory, and a read jumps to the
nearest entry and scans forward at most 4 KB.

**Every record has a checksum.** When the broker restarts without a clean shutdown, it rescans
the newest segment and cuts it off at the first record that is torn or fails its CRC. After a
clean shutdown it trusts the saved index and skips the scan.

**Committed offsets are stored in the broker's own log.** Commits go into the internal
`__consumer_offsets` topic and the broker replays it on startup. Kafka does the same thing, so
there is no second database to keep in sync.

**Consumers wait on the broker.** A fetch with nothing to return waits on the broker until an
append arrives or the timeout passes. So an idle consumer costs one open request instead of a
busy polling loop.

**The producer batches.** `send` queues the record and returns a future. A background thread
sends a partition's batch when it is full or when its oldest record has waited a few
milliseconds. Records with the same key always go to the same partition, so a room's events
stay in order.

### What's simplified

- There is one broker and no replication.
- Consumers are given partitions directly. There is no group rebalancing yet.
- The offsets topic is never compacted, so it grows with every commit.
- Each connection is served by its own thread, which is fine for tens of clients but not thousands.

## The ingest gateway

Event sources don't speak the broker's binary protocol. They POST JSON to the gateway, which
checks each event and produces it to the broker.

```
 POST /v1/events  [ {event}, {event}, ... ]
        │
        ▼
 envelope check ──ok──▶ raw-events    keyed by room code, record time = event time
        │
        └──bad──────▶ dead-letters  { "reason": ..., "receivedAt": ..., "event": ... }
```

The gateway is not a stream processor, and it keeps nothing between requests. It only checks
the shared envelope, which means a known source and type, an event id, a room code, an event
time within the last 7 days, and an object payload. Everything after that, like dropping
duplicates and normalizing fields, is the job of the cleaning job on the stream engine.

The gateway's code doesn't know about games. The allowed sources and event types come from a
schema file. By default that's the bundled
[doodle-event-schema.json](doodle-analytics/src/main/resources/doodle-event-schema.json), which
covers Doodle Room and the AI player, and `--schema` points it at a different one.

| Response | When |
| --- | --- |
| `200` with accepted and rejected counts and a reason for each rejected index | the batch was stored, including its dead letters |
| `400` | the body isn't a JSON array. It still goes to `dead-letters` so it can be inspected |
| `413` | the body is over 1 MB or has more than 1000 events. Nothing is stored |
| `503` | the broker couldn't be reached. Retry the whole batch |

A `200` only comes back after the broker has every event in the batch. After a `503`, some of
the batch may already be stored, so a retry can repeat events. That's fine, since every event
has an id and the cleaning job drops repeats.

`GET /v1/stats` returns counters for received, accepted, rejected, and failed batches, and
`GET /health` is for liveness checks.

What's simplified here is that there's no authentication. The gateway is meant to run next to
the event sources, not on the open internet.

## The load generator

The load generator plays many simulated Pictionary games at once and sends their events through
the real gateway at a target rate. It produces every Doodle Room event type plus the AI player's
telemetry, with the same fields as the real publishers, so everything downstream can be tested
without anyone playing.

The games are shaped like real play, so the analytics jobs will have real patterns to find.
Easy words get guessed more often than hard ones, guesses get better as the drawing fills in,
AI players do worse than humans on hard words, and an AI drawing that fell back to the
placeholder shape is rarely guessed. Each AI guess attempt is followed by the server's verdict
with the same turn id, just like the real bot and server.

It can also mix in trouble, each as a fraction of events.

| Trouble | What it does | What should catch it |
| --- | --- | --- |
| bad events | extra malformed events, like a missing room code or an unknown type | the gateway sends them to `dead-letters` |
| duplicates | the same event sent twice with the same id, like a publisher retry | the cleaning job drops repeats |
| late events | an event held back for a while before sending, keeping its original event time | the stream engine's watermarks |

With `--seed`, a run plays exactly the same games and the same trouble every time.

On my laptop, with the broker, the gateway, and the generator all running locally, it kept up
with the target rate and lost nothing.

| Target | Reached | Accepted | Bad events rejected | Lost | POST latency p50 / p99 |
| --- | --- | --- | --- | --- | --- |
| 2,000 events/s | 1,999/s | 20,189 | 175 of 175 | 0 | 6 ms / 40 ms |
| 10,000 events/s | 9,993/s | 100,931 | 988 of 988 | 0 | 4 ms / 15 ms |

## Running it

You need JDK 17 or newer and Maven 3.6 or newer.

```bash
mvn package
java -jar broker/target/mini-stream-broker.jar --port 9092 --data-dir ./data
```

Run `java -jar broker/target/mini-stream-broker.jar --help` for the other flags, which cover
segment size, retention, and fsync behavior.

Then start the gateway in another terminal and send it an event.

```bash
java -jar doodle-analytics/target/doodle-analytics.jar --port 8090 --broker localhost:9092

curl -X POST localhost:8090/v1/events -d "[{\"eventId\": \"e1\", \"source\": \"doodle-room\",
  \"type\": \"GUESS\", \"roomCode\": \"K3QX7\", \"eventTime\": $(date +%s)000, \"payload\": {}}]"
```

Or point the load generator at it. Run it with `--help` to see every option.

```bash
java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.loadgen.LoadGenMain \
  --rate 2000 --seconds 30 --rooms 100 --late-fraction 0.05 --seed 1
```

Using the client from Java looks like this.

```java
try (AdminClient admin = new AdminClient("localhost:9092")) {
    admin.createTopicIfMissing("game-events", 4);
}

try (Producer producer = new Producer("localhost:9092")) {
    producer.send("game-events", "room-K3QX", "{\"type\":\"GUESS\"}");
}

try (Consumer consumer = new Consumer("localhost:9092", Consumer.Config.of("dashboard"))) {
    consumer.subscribe("game-events");
    for (ConsumerRecord r : consumer.poll(Duration.ofSeconds(1))) {
        System.out.println(r.partition() + "/" + r.offset() + " " + r.valueString());
    }
    consumer.commitSync();
}
```

## Tests

```bash
mvn test
```

The storage tests cover record encoding, reads from any offset, the size limit on reads,
recovery from a torn write and from a corrupted record, an index that points past the end of
the log, segment rolling, size and age retention, and readers running while a writer appends.
The broker tests start a real broker on a free port and check key ordering across partitions,
resuming a consumer group, surviving a restart, a client reconnecting after the server restarts,
long poll timing, error codes, and a consumer recovering after retention deleted its position.
The gateway tests send real HTTP requests to a gateway backed by a real broker. They read the
topics back to check where each event landed, and they cover bad bodies, size limits, stats, and
a broker outage followed by recovery. The schema tests check the bundled Doodle schema and that
malformed schema files are refused at startup. The load generator tests check that simulated
games are consistent and pass the gateway's checks, that a seed repeats a game exactly, and that
easy words really are guessed more than hard ones. One more test runs the generator against a
real gateway and broker and checks that every good, bad, duplicate, and late event landed where
it should.
