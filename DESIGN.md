# mini-stream design and plan

This is the plan for the whole project. Milestone 1 is built. The rest is the roadmap.

## Goal

Build a streaming ETL pipeline from scratch in Java, with a log broker modeled on Kafka and a
stream processor modeled on Flink. Then point it at real data. That data is the live game
events from [Doodle Room](https://github.com/dvdliu/Doodle-Room) Pictionary games. The output is
a dashboard of game analytics, such as which words are hardest, how fast people guess, and how
many rooms are active right now.

Last, run the same pipeline on real Kafka and real Flink and compare the numbers. That shows the
from-scratch parts are honest and also that I can use the real tools.

## Architecture

```
 Doodle Room            ingest gateway          mini-stream broker            stream jobs               sink + dashboard
 (PictionaryServer)     (HTTP, validates)       (Kafka-like log)              (Flink-like engine)
┌──────────────┐  POST  ┌──────────────┐ produce ┌────────────────────┐ fetch ┌──────────────────┐ upsert ┌─────────────┐
│ GameRoom     │──────▶│ schema check │───────▶│ game-events  (x4)  │─────▶│ word difficulty  │──────▶│ SQLite      │
│ EventPublisher│ batch │ enrich       │        │ strokes      (x4)  │      │ guess latency    │       │ HTTP API    │
└──────────────┘       │ dead letters │───┐    │ dead-letters (x1)  │      │ active rooms     │       │ dashboard   │
                       └──────────────┘   └──▶│ __consumer_offsets │      │ (checkpointed)   │       └─────────────┘
                                               └────────────────────┘      └──────────────────┘
```

## Components

### 1. Broker (milestone 1, done)

A single-node log broker with a binary protocol over TCP.

- Each topic has a fixed number of partitions. Each partition is an append-only log.
- A partition log is split into segment files. Each segment has a `.log` file and a sparse
  `.index` file that maps offsets to byte positions, so a read can jump close to its starting
  offset instead of scanning the whole file.
- Every record carries a CRC32C checksum. On startup after a crash, the last segment is scanned
  and any torn or corrupt tail is cut off.
- Segments roll when they reach a size limit. Old segments are deleted by size or age.
- Consumer group offsets live in an internal topic called `__consumer_offsets`, the same way
  Kafka does it. The broker replays that topic on startup to rebuild the offset table.
- Fetch requests can long poll. A consumer waits on the broker until new data arrives or the
  wait times out, so it does not have to spin.
- Writes are fsynced on a timer by default, or after every N messages if configured.

Kept out on purpose for now, and listed under later work
- Replication and leader election. There is one broker.
- Consumer group rebalancing. A consumer is assigned partitions directly.
- Log compaction. The offsets topic grows forever until compaction is added.

### 2. Ingestion

Doodle Room gets a small `EventPublisher` that is off unless the `MINISTREAM_INGEST_URL`
environment variable is set. When it is on, `GameRoom` hands it events and it POSTs them in
small batches to the ingest gateway, using only `java.net.http`. Doodle Room does not depend on
mini-stream at all, so it still builds and runs the same way without it.

The ingest gateway is part of this repo. It checks each event against the schema, adds an
ingest timestamp, and produces it to the right topic keyed by room code. Events that fail
validation go to `dead-letters` with the reason attached, so bad data is kept for inspection
instead of being dropped.

Keying by room code means every event for a room lands in the same partition in order. That is
what lets the stream jobs reason about a turn as a sequence.

### Event schema

All events share an envelope.

```json
{
  "eventId": "8f0c1c3e-...",
  "type": "GUESS",
  "roomCode": "K3QX",
  "eventTime": 1765990000123,
  "payload": { }
}
```

| Type | Payload | Topic |
| --- | --- | --- |
| `ROOM_CREATED` | host id | game-events |
| `PLAYER_JOINED` / `PLAYER_LEFT` | player id, player count | game-events |
| `GAME_STARTED` | rounds, draw time, categories, player count | game-events |
| `TURN_STARTED` | turn id, round, drawer id | game-events |
| `WORD_CHOSEN` | turn id, word, category, options offered | game-events |
| `GUESS` | turn id, player id, kind (normal, close, correct), seconds left, points | game-events |
| `TURN_ENDED` | turn id, word, reason, correct count, guesser count | game-events |
| `GAME_OVER` | final scores | game-events |
| `STROKE` | turn id, point count, brush size, clear flag | strokes |

Guess text is never sent, only its kind, so nothing people type in chat ends up in the pipeline.
Strokes are summarized per message instead of sending raw coordinates.

`eventId` lets the sink drop duplicates, which matters once the publisher retries.

### 3. Stream engine

A small dataflow engine with a Flink style API.

```java
env.source(BrokerSource.of("game-events", eventDecoder))
   .assignTimestampsAndWatermarks(maxOutOfOrderness(Duration.ofSeconds(5)))
   .filter(e -> e.type() == GUESS)
   .keyBy(e -> e.word())
   .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
   .aggregate(new GuessStats())
   .sink(SqliteUpsertSink.into("word_stats"));
```

Pieces to build, in order
- Job graph of operators connected by bounded queues, with backpressure when a queue fills.
- Parallelism. `keyBy` hashes the key to pick a downstream subtask.
- Event time, watermarks, and allowed lateness. Late events go to a side output instead of
  being dropped silently.
- Tumbling, sliding, and session windows. Session windows fit a Pictionary turn well.
- Keyed state that operators can read and write per key.
- Checkpointing with barriers that flow through the graph, the Chandy-Lamport idea Flink uses.
  A checkpoint saves operator state and the source offsets together. On restart the job loads
  the last checkpoint and rewinds the sources to those offsets.
- Exactly-once output. The sink upserts by a deterministic key, such as window plus word, so
  replaying after a crash rewrites the same rows instead of double counting.

### 4. Jobs

| Job | What it computes | Window |
| --- | --- | --- |
| Word difficulty | per word, rate of correct guesses, close guesses, and average time to first correct guess | tumbling, 1 minute, plus all time totals |
| Turn summary | per turn, joins `TURN_STARTED`, `WORD_CHOSEN`, guesses, and `TURN_ENDED` into one row | session per turn id |
| Active rooms | rooms and players with any event in the last 5 minutes | sliding, 5 minutes every 30 seconds |
| Drawing effort | strokes per turn compared with whether the word got guessed | session per turn id |

### 5. Sink and dashboard

Jobs write to SQLite through the upsert sink. A small HTTP server reads it and serves a JSON API
and one dashboard page. The website project page links to the dashboard and shows a static
snapshot so it still works when nothing is running.

### 6. Load and benchmarks

- A load generator that plays fake games and produces events at a chosen rate. The Doodle Room AI
  player can also be pointed at a real server to make real games.
- A benchmark for broker throughput and end to end latency at different batch sizes.
- A `docker-compose.yml` that runs real Kafka and real Flink. The same events and the same word
  difficulty job run on both stacks, and the benchmark prints the two side by side.
- A failure test that kills the job in the middle of a run and checks that the final counts
  still match a run with no crash.

## Milestones

| # | Milestone | Status |
| --- | --- | --- |
| 1 | Broker with segmented log, index, recovery, retention, offsets topic, long poll, TCP protocol, Java client, tests | done |
| 2 | Event schema, Doodle Room `EventPublisher`, ingest gateway with dead letters, load generator | next |
| 3 | Stream engine core with operators, keyBy, parallelism, backpressure, event time, watermarks, windows | |
| 4 | Keyed state, barrier checkpointing, recovery, upsert sink, crash test | |
| 5 | Analytics jobs, SQLite sink, dashboard | |
| 6 | Benchmarks against real Kafka and Flink in docker-compose | |
| 7 | Website project page, diagram, demo video | |

Later work if there is time
- Consumer groups with rebalancing when consumers join or leave.
- Log compaction, starting with the offsets topic.
- Leader and follower replication across brokers.

## Wire protocol

Every message is a frame with a 4 byte length and then a payload. All integers are big endian.

```
request   = apiKey int16, correlationId int32, body
response  = correlationId int32, errorCode int16, body (only when errorCode is 0)
string    = length int16, UTF-8 bytes   (length -1 means null)
bytes     = length int32, raw bytes     (length -1 means null)
```

| API | Request body | Response body |
| --- | --- | --- |
| `CREATE_TOPIC` (1) | topic, partitions int32 | nothing |
| `METADATA` (2) | count int32, topics (0 means all) | count, then per topic name, error int16, partitions int32 |
| `PRODUCE` (3) | topic, partition int32, count int32, then per record timestamp int64, key, value | baseOffset int64 |
| `FETCH` (4) | maxWaitMs int32, maxBytes int32, count int32, then per partition topic, partition int32, offset int64 | count, then per partition topic, partition, error, logStartOffset int64, logEndOffset int64, record count, records |
| `LIST_OFFSETS` (5) | topic, partition int32, which int64 (-2 earliest, -1 latest) | offset int64 |
| `COMMIT_OFFSET` (6) | group, topic, partition int32, offset int64 | nothing |
| `FETCH_OFFSET` (7) | group, topic, partition int32 | offset int64 (-1 if none) |

## Record format on disk

```
offset       int64
length       int32   bytes that follow this field
crc          int32   CRC32C of everything after this field
timestamp    int64
keyLength    int32   -1 for a null key
key          bytes
valueLength  int32   -1 for a null value
value        bytes
```

Index entries are 8 bytes, a 4 byte offset relative to the segment base and a 4 byte position
in the `.log` file. An entry is written about every 4 KB of log data.
