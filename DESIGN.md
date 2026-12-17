# mini-stream design and plan

This is the plan for the whole project. Milestone 1 is built. The rest is the roadmap.

## Goal

Build a streaming ETL pipeline from scratch in Java, with a log broker modeled on Kafka and a
stream processor modeled on Flink. Then point it at real data. That data comes from two places.

- Live game events from [Doodle Room](https://github.com/dvdliu/Doodle-Room) Pictionary games.
- Telemetry from the [Doodle Room AI Player](https://github.com/dvdliu/doodle-room-ai-player),
  the bot that plays Pictionary with Claude.

The output is a dashboard of game analytics, such as which words are hardest, how fast people
guess, and how many rooms are active right now. It also compares the AI player with humans, for
example how many strokes it needs before it guesses right and what each correct guess costs.

Last, run the same pipeline on real Kafka and real Flink and compare the numbers. That shows the
from-scratch parts are honest and also that I can use the real tools.

## Architecture

```
 sources                 ingest gateway        broker                     stream jobs                    sink + dashboard

┌──────────────────┐                        ┌──────────────────┐       ┌───────────────────┐
│ Doodle Room      │  POST  ┌───────────┐   │ raw-events  (x4) │──────▶│ cleaning job      │
│ EventPublisher   │──────▶│ envelope  │──▶│                  │       │ dedupe, normalize,│
└──────────────────┘ batch  │ check     │   │                  │◀──────│ split by source   │
┌──────────────────┐        │           │   │ game-events (x4) │       └───────────────────┘
│ AI player        │──────▶│ produce   │   │ strokes     (x4) │       ┌───────────────────┐ upsert ┌───────────┐
│ telemetry        │  POST  └─────┬─────┘   │ ai-events   (x4) │──────▶│ analytics jobs    │──────▶│ SQLite    │
└──────────────────┘              │         │ dead-letters(x1) │       │ (checkpointed)    │       │ HTTP API  │
                                  └────────▶│ __consumer_offsets│      └───────────────────┘       │ dashboard │
                                  malformed └──────────────────┘                                   └───────────┘
```

## Code layout

The platform is kept apart from the one app built on it. The broker, client, and stream engine
are general purpose and never mention games. Everything about Doodle Room lives in
`doodle-analytics`.

| Module | Contents | Depends on |
| --- | --- | --- |
| `client` | wire protocol, producer, consumer, admin client | the JDK only |
| `broker` | storage, request handling, TCP server | `client`, which holds the protocol, the same split Kafka uses |
| `stream` | the stream engine | `client` |
| `doodle-analytics` | ingest gateway, event schema, cleaning and analytics jobs, dashboard | `client`, `stream`, Gson |

If the broker or the engine ever becomes its own repo, it can move out as one folder.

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

The ingest gateway is the front door to the pipeline. It is not a stream processor. It is
closer to Kafka's REST proxy or an event collector, and it is stateless on purpose. All real
transformation happens later in the stream engine, so the gateway only has to be fast and
reliable.

For each batch it receives, the gateway does three things.
- Checks each event's envelope. It needs a known `source`, a `type`, a room code, an event id,
  and a sane event time.
- Sends events that fail that check to `dead-letters` with the reason attached, so bad data is
  kept for inspection instead of being dropped.
- Adds an ingest timestamp and produces everything else to `raw-events`, keyed by room code.

Keying by room code means every event for a room lands in the same partition in order. That is
what lets the stream jobs reason about a turn as a sequence.

The gateway's code has no list of games or event types. It reads the allowed sources and types
from a schema file at startup. The Doodle Room and AI player schema is bundled as
`doodle-event-schema.json`, and adding a new source means editing that file, not the gateway.

The gateway answers once the broker has the batch. If a request fails, the sender retries the
whole batch. That can create duplicates, and the cleaning job removes them by event id.

#### Doodle Room publisher

Doodle Room has a small `HttpEventPublisher` that is off unless the `MINISTREAM_INGEST_URL`
environment variable is set. When it is on, `GameRoom` reports events through a
`GameEventReporter`, and the publisher POSTs them in batches to the gateway, using only
`java.net.http`. Doodle Room does not depend on mini-stream at all, so it still builds and runs
the same way without it.

Publishing only adds the event to a bounded in-memory queue, so a game never waits on the
network. A 5xx or network error retries the same batch with backoff, and if the queue fills up
during a long outage, new events are dropped and counted. Losing some analytics is better than
stalling a game.

Doodle Room also learns which players are bots. The AI player adds `"clientType": "bot"` to
its `CREATE_ROOM` and `JOIN_ROOM` messages. `Player` keeps that flag, and every event about a
player carries it, so any metric can be split into AI and human.

#### AI player telemetry

The Python bot has a matching publisher, also off unless `MINISTREAM_INGEST_URL` or
`--ingest-url` is set. It reports what only the bot knows, such as how long Claude took, how many
tokens it used, and how much of the drawing it saw before each guess. It uses only the standard
library and behaves like the Java publisher, with a bounded queue, batches, and retries.

Doodle Room sends `gameId` with `GAME_STARTED` and `turnId` with `TURN_START` to every player.
The bot copies both onto its own events, along with its player id, so its events and the
server's events can be joined on the same keys.

Events from the two sources arrive out of order. In a test game, the bot's last guess attempt
reached the broker after the server's `TURN_ENDED` for that turn, since each source batches on
its own timer. Joins therefore have to go by event time with some allowed lateness, not by
arrival order.

### Event schema

All events share an envelope.

```json
{
  "eventId": "8f0c1c3e-...",
  "source": "doodle-room",
  "type": "GUESS",
  "roomCode": "K3QX",
  "eventTime": 1765990000123,
  "payload": { }
}
```

`source` is `doodle-room` or `ai-player`. `eventId` lets the pipeline drop duplicates after a
retry.

Events from Doodle Room

| Type | Payload | Clean topic |
| --- | --- | --- |
| Type | Payload | Clean topic |
| --- | --- | --- |
| `ROOM_CREATED` | `hostId`, `hostIsBot` | game-events |
| `PLAYER_JOINED` | `playerId`, `isBot`, `playerCount` | game-events |
| `PLAYER_LEFT` | `playerId`, `isBot`, `playerCount`, `phase` | game-events |
| `GAME_STARTED` | `gameId`, `rounds`, `drawSeconds`, `categories`, `customWordCount`, `playerCount`, `botCount` | game-events |
| `TURN_STARTED` | `gameId`, `turnId`, `round`, `drawerId`, `drawerIsBot` | game-events |
| `WORD_CHOSEN` | `gameId`, `turnId`, `word`, `category` (easy, medium, hard, custom), `optionsOffered`, `autoPicked`, `drawerIsBot` | game-events |
| `STROKE` | `gameId`, `turnId`, `drawerIsBot`, `tool` (pen, line, clear), `pointCount`, `brushSize`, `clear` | strokes |
| `GUESS` | `gameId`, `turnId`, `playerId`, `isBot`, `kind` (normal, close, correct), `secondsLeft`, `points`, `correctOrder` | game-events |
| `TURN_ENDED` | `gameId`, `turnId`, `word` (null if none was chosen), `reason` (timeout, all_guessed, drawer_left, game_over), `correctCount`, `guesserCount`, `secondsUsed`, `strokeCount`, `drawerIsBot` | game-events |
| `GAME_OVER` | `gameId`, `roundsPlayed`, `scores` with `playerId`, `isBot`, `score`, and `rank` per player | game-events |

Players appear only as a random id and a bot flag, never by name. Human guess text is never
sent, only its kind, so nothing people type in chat ends up in the pipeline. The browser sends
one `DRAW` message per mouse movement, so the publisher counts the points of each stroke and
sends one `STROKE` when the stroke ends. Each turn gets exactly one `TURN_ENDED`, even when the
drawer leaves or the game ends in the middle of the turn.

Events from the AI player

| Type | Payload | Clean topic |
| --- | --- | --- |
| `AI_GUESS_ATTEMPT` | `attemptNumber`, `guess`, `sent`, `passed`, `repeated`, `strokesOnCanvas`, `pointsOnCanvas`, `lettersRevealed`, `letterCount`, `secondsLeft`, `latencyMs`, `inputTokens`, `outputTokens` | ai-events |
| `AI_SKETCH_PLANNED` | `word`, `strokeCount`, `pointCount`, `latencyMs`, `inputTokens`, `outputTokens`, `usedFallback` | ai-events |
| `AI_SKETCH_DRAWN` | `word`, `completed`, `strokesPlanned`, `strokesSent`, `pointsSent`, `planWaitMs`, `secondsUsed`, `fractionOfDrawTime` | ai-events |
| `AI_ERROR` | `stage` (guess, plan, draw), `errorKind` | ai-events |

Every AI event also has `gameId`, `turnId`, `playerId`, `mode` (claude or offline), and `model`.

The bot's guesses are not human chat, so their text is included. The server later reports
whether each one was correct through its own `GUESS` event, and the pipeline joins the two.

### 3. Stream engine

A small dataflow engine with a Flink style API. The README has the full description.

```java
env.fromSource(rawEvents, WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner(GameEvent::eventTime).withIdleness(Duration.ofSeconds(10)), "raw-events")
   .filter(e -> e.is("doodle-room", "TURN_ENDED"))
   .keyBy(e -> e.string("word"))
   .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
   .allowedLateness(Duration.ofSeconds(30))
   .aggregate(new WordStats.Aggregate())
   .sinkTo(wordStatsTopic);
```

Built in milestone 3
- Job graph of operators connected by bounded queues, with backpressure when a queue fills.
- Parallelism, with forward, rebalance, and hash exchanges. `keyBy` hashes the key to pick a
  downstream subtask.
- Broker source, bounded or endless, and broker sink.
- Event time with watermarks per partition, the minimum across channels, and idleness.
- Tumbling, sliding, and session windows with allowed lateness. Late events go to a side output
  instead of being dropped silently.

Built in milestone 4 so far
- Checkpointing with aligned barriers that flow through the graph, the Chandy-Lamport idea Flink
  uses. A checkpoint saves operator state and source offsets together. A failed job restarts
  from the latest checkpoint, and a job can be started from the latest checkpoint on disk after
  its process was killed. Tested by failing jobs on purpose and by `kill -9` on a live job.
- Keyed state with value and map state, time to live, and per key event-time timers, through
  `KeyedProcessFunction`. The cleaning job uses it to remember which event ids it has seen.
- Interval joins between two keyed streams on event time. The AI guess quality job uses one to
  match each guess attempt with the end of its turn, which says what the word was.

- Exactly-once output. The JDBC upsert sink writes `INSERT ... ON CONFLICT DO UPDATE` and commits
  at checkpoints and on a timer, so replaying after a crash rewrites the same rows instead of
  double counting. Tested with `kill -9` on a live job writing to SQLite against a baseline.

Notes for later
- The broker sink is at least once. Making it exactly once would need transactions in the broker,
  so for now the jobs that read its topics drop duplicates by event id.
- The dashboard should open the SQLite file read only, and only once it exists. A reader that
  creates the file at the same moment as the sink can make SQLite treat the sink's file as moved
  and refuse its writes, which a test ran into.

### 4. Jobs

The first job is the transform step of the ETL. The rest are analytics on its output. They are
built as one AnalyticsJob that reads the clean topics once and writes six SQLite tables:
`word_stats`, `guessing_stats` for AI vs human guessers, `drawing_stats` for AI vs human drawers
and drawing effort, `active_rooms`, and `ai_guess_quality` and `ai_stats` from the interval join.
The turn summary below was folded into those tables rather than kept as its own job.

| Job | What it computes | Windowing and state |
| --- | --- | --- |
| Cleaning (done) | Drops duplicate event ids, checks each type's required payload fields, normalizes words and room codes, adds the ingest lag, and routes each event to `game-events`, `strokes`, or `ai-events`, with bad payloads going to `dead-letters` | keyed map state of seen event ids per room, expiring after 10 minutes |
| Word difficulty | per word, rate of correct guesses, close guesses, and average time to first correct guess | tumbling, 1 minute, plus all time totals |
| Turn summary | per turn, joins `TURN_STARTED`, `WORD_CHOSEN`, guesses, and `TURN_ENDED` into one row | session per turn id |
| Active rooms | rooms and players with any event in the last 5 minutes, split into humans and bots | sliding, 5 minutes every 30 seconds |
| Drawing effort | strokes per turn compared with whether the word got guessed | session per turn id |
| AI vs human | correct guess rate, time to guess, and final placement for bots and humans | tumbling, 1 hour, plus all time totals |
| AI guess quality | joins each `AI_GUESS_ATTEMPT` with the server's `GUESS` verdict. Gives attempts and strokes needed per correct guess, and the words the AI misses that humans get | interval join on turn id within the turn, then per word totals |
| AI cost and latency | p50 and p95 Claude latency, tokens per guess, cost per correct guess, and how often sketch planning falls back | tumbling, 1 hour |
| AI as drawer | how often humans guess the AI's drawings compared with human drawings, against stroke count | session per turn id |

### 5. Sink and dashboard

Jobs write to SQLite through the upsert sink. A small HTTP server reads it and serves a JSON API
and one dashboard page. The dashboard has a game panel and an AI player panel. The website
project page links to the dashboard and shows a static snapshot, so it still works when nothing
is running.

### 6. Load and benchmarks

- A load generator (done) that plays simulated games, including bot telemetry, and sends their
  events through the gateway at a chosen rate. It can mix in malformed events, duplicates, and
  late events, and a seed makes a run repeatable. The real AI player can also be pointed at a
  Doodle Room server to make real games, for example several bots playing each other.
- A benchmark for broker throughput and end to end latency at different batch sizes.
- A `docker-compose.yml` that runs real Kafka and real Flink. The same events and the same word
  difficulty job run on both stacks, and the benchmark prints the two side by side.
- A failure test that kills the job in the middle of a run and checks that the final counts
  still match a run with no crash.

## Milestones

| # | Milestone | Status |
| --- | --- | --- |
| 1 | Broker with segmented log, index, recovery, retention, offsets topic, long poll, TCP protocol, Java client, tests | done |
| 2 | Event schema, ingest gateway with dead letters, Doodle Room `EventPublisher` and bot flag, AI player telemetry, load generator | done |
| 3 | Stream engine core with operators, keyBy, parallelism, backpressure, broker sink, event time, watermarks, windows | done |
| 4 | Keyed state with expiry, interval joins, barrier checkpointing, recovery, upsert sink, crash test | done |
| 5 | Cleaning job, game and AI analytics jobs, SQLite sink, dashboard | in progress, cleaning and analytics jobs done, dashboard next |
| 6 | Benchmarks against real Kafka and Flink in docker-compose | |
| 7 | Website project page, diagram, demo video | |

Milestone 2 touches three repos. The gateway and load generator live here. The publisher and
bot flag go in Doodle Room, and the telemetry goes in the AI player. Each change there stays off
unless the ingest URL is set.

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
