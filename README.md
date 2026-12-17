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
| [`stream`](stream) | the Flink-like stream engine, with operators, keyBy, watermarks, windows, and broker connectors | `client` |
| [`doodle-analytics`](doodle-analytics) | the ingest gateway, event schema, load generator, and jobs | `client`, `stream`, Gson |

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
| Stream engine with parallel operators, backpressure, watermarks, and windows | done |
| Word stats job, the first job on the engine | done |
| Checkpointing with aligned barriers, restarts, and restore after a crash | done |
| Keyed state with time to live, keyed process functions, and interval joins | done |
| JDBC upsert sink, with word stats written to SQLite | done |
| Cleaning job that drops duplicates, checks payloads, and routes events | done |
| Analytics job writing six SQLite tables, including the AI guess join | done |
| Dashboard reading the analytics tables | done |
| Benchmarks against real Kafka and Flink | next |
| Analytics jobs and dashboard | planned |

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

**Clients retry what is safe to repeat.** A fetch, a metadata lookup, an offset lookup, or an
offset commit gives the same result if sent twice, so on a network error the client retries it a
few times on a fresh connection. A produce is not retried there, since the broker may already
have stored it. The gateway answers 503 instead and the sender retries the whole batch, and the
cleaning job drops the repeats by event id. I added this after two runs, one in a test and one
in a live job, where a connection to the broker was reset for a reason I could not pin down or
reproduce under heavy load, so the broker now also logs the reason whenever a connection ends.

**Consumers wait on the broker.** A fetch with nothing to return waits on the broker until an
append arrives or the timeout passes. So an idle consumer costs one open request instead of a
busy polling loop.

**The producer batches.** `send` queues the record and returns a future. A background thread
sends a partition's batch when it is full or when its oldest record has waited a few
milliseconds. Records with the same key always go to the same partition, so a room's events
stay in order.

### Keyed state

For logic that windows do not cover, a `KeyedProcessFunction` handles one record at a time with
state that belongs to the record's key.

```java
class Dedupe extends KeyedProcessFunction<String, GameEvent, GameEvent> {
    private MapState<String, Boolean> seen;

    public void open(StateContext state) {
        seen = state.mapState("seen-ids", Duration.ofMinutes(10)); // forget ids after 10 minutes
    }

    public void processElement(GameEvent e, Context<String, GameEvent> ctx) {
        if (!seen.contains(e.eventId())) {
            seen.put(e.eventId(), true);
            ctx.collect(e);
        }
    }
}

events.keyBy(GameEvent::roomCode).process(Dedupe::new);
```

A state handle has no key of its own. Before each record or timer, the operator sets the
current key, so the handle always reads and writes the state of the record being handled. That
is also why `process` takes a supplier like `Dedupe::new`. Every parallel subtask gets its own
function and its own handles, instead of sharing one instance across threads.

State can expire. As in Flink, the time to live is wall clock time, it starts again on every
write, an expired value reads as missing at once, and a sweep about once a second frees the
memory. State and per key timers both go into checkpoints.

### Interval joins

An interval join pairs records from two keyed streams that have the same key and event times
close enough together.

```java
attempts.keyBy(Attempt::turnId)
    .intervalJoin(turnsEnded.keyBy(TurnEnded::turnId))
    .between(Duration.ZERO, Duration.ofMinutes(2))   // the turn ended up to 2 minutes after the attempt
    .process((attempt, ended, out) -> out.collect(new Scored(attempt, ended.word())));
```

Each left record at time t matches every right record of the same key between t + lower and
t + upper. Both sides wait in a buffer per key, sorted by time, and each match is made once by
whichever side arrives second. A buffered record is dropped as soon as the watermark rules out
any more matches for it, so the buffers stay as small as the bounds allow. A record at or before
the watermark is late, since its partners may be gone, and is dropped and counted instead.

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

## The stream engine

A small dataflow engine with a Flink style API. A job is described first and only runs when it
is executed.

```java
StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
env.fromSource(rawEvents, WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner(GameEvent::eventTime)
                .withIdleness(Duration.ofSeconds(10)), "raw-events")
   .filter(e -> e.is("doodle-room", "TURN_ENDED"))
   .keyBy(e -> e.string("word"))
   .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
   .allowedLateness(Duration.ofSeconds(30))
   .sideOutputLateData(LATE)
   .aggregate(new WordStats.Aggregate())
   .sinkTo(wordStatsTopic);
env.execute("word stats");
```

That is the real [WordStatsJob](doodle-analytics/src/main/java/com/ministream/jobs/WordStatsJob.java),
which works out how hard each word is from the turns it was drawn in.

```
                 ┌─ source 0 ─┐   forward   ┌─ filter 0 ─┐    hash     ┌─ window 0 ─┐
 raw-events  ──▶ ├─ source 1 ─┤ ──────────▶ ├─ filter 1 ─┤ ──by word──▶ ├─ window 1 ─┤ ──▶ word-stats
 (4 partitions)  ├─ source 2 ─┤             ├─ filter 2 ─┤             ├─ window 2 ─┤
                 └─ source 3 ─┘             └─ filter 3 ─┘             └─ window 3 ─┘
                  watermarks                  each box is a thread with a bounded input queue
                  per partition
```

| Part | Where | What it does |
| --- | --- | --- |
| API | `DataStream`, `KeyedStream`, `WindowedStream`, `IntervalJoin` | map, filter, flatMap, keyBy, rebalance, windows, keyed process functions, interval joins, side outputs, custom operators |
| Runtime | `runtime/JobRunner`, `OperatorTask`, `SourceTask` | Splits each operator into parallel subtasks, one thread each, wired together with bounded queues |
| Event time | `WatermarkStrategy`, `runtime/SourceTask` | Watermarks per partition, the minimum across channels, and idleness |
| Timers | `runtime/TimerService` | Event-time timers that fire in order as the watermark passes them |
| Windows | `windows/*` | Tumbling, sliding, and session windows with allowed lateness and late data side outputs |
| Connectors | `connectors/*` | Broker source, in bounded or endless mode, broker sink, JDBC upsert sink, plus in-memory ones for tests |
| Keyed state | `state/*`, `operators/KeyedProcessOperator` | Value and map state per key, with time to live, and event-time timers per key |
| Interval joins | `operators/IntervalJoinOperator` | Joins two keyed streams on key and a range of event time |
| Checkpoints | `runtime/CheckpointCoordinator`, `OperatorTask` | Aligned barriers, snapshots of operator state and source offsets, restarts from the latest checkpoint |

### Design choices

**Backpressure comes from bounded queues.** Each subtask reads from one queue of fixed size. When
a slow operator lets its queue fill up, the subtasks writing to it block, and so on back to the
source, which stops reading from the broker. Memory stays flat no matter how far behind a job
falls, and the broker simply keeps the backlog. A test checks that a slow sink never lets the
source run more than 12 records ahead.

**Watermarks are tracked per partition, then as a minimum.** Each topic partition is in order on
its own, but partitions can be far apart in time, so the source makes a watermark per partition
and sends the smallest. Every operator subtask does the same across its input channels. Records
are routed as usual, but watermarks go to every downstream subtask, since each one needs to know
how far every input has got.

**Quiet partitions are marked idle.** Rooms are spread over partitions by room code, so with few
games a partition can sit empty. Without idleness, that partition would keep the watermark at its
last event and no window would ever close. After the idle timeout the partition is left out of
the minimum, and if a whole subtask goes quiet it tells downstream it is idle.

**Windows keep accumulators, not records.** A window folds each record into an accumulator as it
arrives, so a window holding a million turns costs one small object. Each window has a timer at
its end to fire it and one at its end plus the allowed lateness to delete it. A record that lands
between the two updates the window and fires it again, marked as a late firing. A record after
that goes to the late data side output, and both are counted in the metrics.

**Operators are single threaded.** One thread runs each subtask and calls its operator, so
operator state needs no locks. Parallelism comes from more subtasks, not threads inside one.

### What's simplified

- It all runs in one JVM. Flink spreads subtasks over machines and sends records over the
  network. Here records are passed between threads by reference, so functions must not change
  their input.
- There is no operator chaining, so each operator is its own thread even when two could share one.
- A checkpoint pauses each subtask briefly while it saves, and state is written with Java
  serialization. Flink saves in the background and has its own fast serializers.
- A checkpoint can only be restored with the same parallelism and job graph it was taken with.
- Timers are event time only. State time to live is wall clock time only.
- Everything kept in state must be Serializable. A job that keeps something that is not fails at
  its first checkpoint with a message naming the class.
- The broker sink is at least once. Exactly-once results come from writing them as upserts.
- A checkpoint directory belongs to one running job at a time, enforced with a file lock.
- Only event time. There are no processing-time windows.

### A real run

On my laptop, with the broker, gateway, and load generator running locally, the load generator
sent 60,000 events in 20 seconds with 3% of them held back to arrive late. The word stats job
then read the whole topic back with 4 subtasks in 0.4 seconds and wrote 144 window results. Run
live alongside the load generator with events held back up to 45 seconds, it fired 36 windows a
second time as late turns came in.

## Checkpoints and recovery

Checkpoints follow the same design as Flink, which comes from the Chandy-Lamport snapshot
algorithm.

```
 source ──r r r [B7] r r──▶ ┐
                            ├─▶ window subtask: once B7 has come in on every input, save state,
 source ──r r [B7] r r r──▶ ┘                   send B7 on, then process what was held back
```

1. Every interval, the coordinator asks each source subtask for checkpoint 7. Between polls,
   the source saves its offset in every partition and sends barrier B7 down all of its outputs.
2. When B7 arrives on one input of an operator, anything after it on that input is held back,
   since it belongs after the checkpoint. Once B7 has arrived on every input, the operator saves
   its state, sends B7 on, and goes back to the held back records. This is called alignment.
3. Each subtask sends its state to the coordinator, already serialized, so later changes cannot
   leak in. When all of them have answered, the checkpoint is written to `chk-7.inprogress` and
   renamed to `chk-7`. The rename is atomic, so a crash halfway leaves the previous checkpoint as
   the latest. The three newest are kept.

The result is a consistent cut. Every record before the barriers is in the window state and
every record after them is still unread at the saved offsets. When a subtask fails, the whole
job is stopped, rebuilt, given its state from the latest checkpoint, and the sources go back to
the saved offsets. A job started with `restoreFromLatestCheckpoint` does the same after its
whole process was killed.

Results that were sent after the checkpoint and before the crash get sent again during replay,
with the same values. Writing results as upserts keyed by word and window makes the replays
harmless.

### Writing results to SQLite

`JdbcUpsertSink` writes each result as `INSERT ... ON CONFLICT (key) DO UPDATE`, so a result
written twice leaves one row with the same values. Rows go into one transaction that commits
when the checkpoint barrier reaches the sink, when the input ends, and about every second on a
timer, so a live job's results show up without waiting for a checkpoint. If the job fails, the
uncommitted rows roll back with the failed attempt and the restored job writes them again. The
sink only uses `java.sql`, so the engine has no database code. The word stats job adds the
SQLite driver and writes to a `word_stats` table keyed by word and window start, in WAL mode
so a dashboard can read while the job writes.

**Testing the tests.** The recovery test fails a job part way through and checks that every
window count comes out exactly right. To make sure that test can catch a real mistake, I broke
alignment on purpose so that an operator saved its state on the first barrier without waiting
for the others. The test failed in every run, then passed again once alignment was put back.
I did the same with keyed state and join buffers, making their restore do nothing. The keyed
state test caught it straight away. The join test at first did not, because its sink kept every
result the failed attempt had sent before crashing, which hid the lost matches whenever their
partners happened to arrive before the failure. The test now uses a sink that only keeps results
once a checkpoint barrier flushes it, like a transactional sink, so the final answer has to come
from restored state and replay alone. With that, the broken restore fails every run.

**A real crash.** I ran two copies of the word stats job live on the same load generator events,
a baseline and one with checkpoints every second, each writing to its own SQLite database.
Partway through, the checkpointing copy got `kill -9` and was started again with the same
command, then the two tables were compared row by row.

| | Baseline | Killed and restarted |
| --- | --- | --- |
| Rows in its table | 193 | 193 |
| Total turns counted | 950 | 950 |
| Rows that differ | | 0 |

The restarted copy picked up from checkpoint 14, and no copy of the killed process was left
running. Getting this result right took a few tries, and each wrong result was a real problem.

- My first version of the test started the jobs through a shell function, so `kill -9` only hit
  the shell around the job and the job kept running. A second copy then started next to it on
  the same checkpoints. An earlier version of this README reported that run as a pass, which it
  was not. The test now checks that the process it kills really is the job and that nothing of
  it survives. Running two jobs on one checkpoint directory now fails at startup, since the
  directory is locked.
- Once the kill was real, the tables still differed, but this time the baseline was wrong. The
  SQLite sink only checked its commit interval when a record arrived, so the last burst of
  results before the input went quiet sat uncommitted and was rolled back when the job stopped.
  The sink now commits on a timer.

## The cleaning job

The [CleaningJob](doodle-analytics/src/main/java/com/ministream/jobs/CleaningJob.java) is the
transform step of the ETL. It reads `raw-events` and writes clean events to one topic per kind.

```
raw-events ──▶ key by room ──▶ clean ──┬──▶ game-events
                                       ├──▶ strokes          (side output)
                                       ├──▶ ai-events        (side output)
                                       └──▶ dead-letters     (side output, with the reason)
```

For each event it drops repeats of an event id the room has seen in the last 10 minutes, kept
in keyed map state with a time to live. It checks the payload fields that event type needs,
since the gateway only checks the envelope, and sends events missing one to `dead-letters`
with a reason like `GUESS is missing kind`. It uppercases room codes, trims and lowercases
words and guesses, and adds `ingestLagMs`, the time from the event happening to the gateway
receiving it. Then it routes the event by kind.

It keys by room code rather than event id. A room's duplicates still meet on one subtask, and
keeping a room on one subtask also keeps its events in order, so the clean topics are ordered per
room just like `raw-events`.

The broker sink delivers at least once, so a restore can still repeat events in the clean
topics. The analytics jobs drop repeats again with the same `DropDuplicates` function.

**A live run.** With checkpoints every second, the job ran while the load generator sent 2,000
events a second for 20 seconds, with 3% sent twice. The gateway accepted 41,170 events. The job
dropped 1,180 repeats, exactly as many as the generator sent, and wrote 22,165 game events,
12,052 strokes, and 5,773 AI events, which adds up to the 39,990 distinct events generated.

## The analytics job

The [AnalyticsJob](doodle-analytics/src/main/java/com/ministream/jobs/AnalyticsJob.java) runs
every analysis as one job graph. It reads `game-events` and `ai-events` once each, drops repeats
with `DropDuplicates`, since a restore of the cleaning job can repeat events, and fans the two
streams out to six SQLite tables.

| Table | What it holds | Built with |
| --- | --- | --- |
| `word_stats` | per word, turns, guessers, correct guesses, and time used | tumbling window on `TURN_ENDED` |
| `guessing_stats` | AI and human guessers, how often they are right and with how much time left | tumbling window on `GUESS` |
| `drawing_stats` | AI and human drawers, how often their drawings get guessed and with how many strokes | tumbling window on `TURN_ENDED` |
| `active_rooms` | distinct rooms, players, and bots active recently | sliding window on every event |
| `ai_guess_quality` | per word, how often the AI's guesses were right and how much it had seen | interval join, then a tumbling window |
| `ai_stats` | the AI overall, accuracy, p50 and p95 latency, and tokens per correct guess | interval join, then a tumbling window |

To score an AI guess, the job needs the word, which the AI's own event does not have. So each
`AI_GUESS_ATTEMPT` is joined by turn id with the `TURN_ENDED` that follows it within 10 minutes,
which names the word. Both sides are mapped to small serializable records first, since join
buffers go into checkpoints.

Every table is keyed by its group and window start and written as upserts, so late firings and
replays overwrite rows. All six sinks share one SQLite file. Switching a file to WAL mode needs
it to itself, so the job creates the file, its tables, and WAL mode from one connection before
any sink connects, and the sinks wait on each other with a busy timeout.

**A live run.** The cleaning and analytics jobs ran with checkpoints while the load generator
played a minute of games at 1,000 events a second, 40% of players being AI. The tables found
the patterns the simulation builds in, and one it does not spell out.

| Question | Answer |
| --- | --- |
| Who guesses better? | humans, 38% of guesses right against 32% for the AI |
| Hardest words, with 10 or more turns | gravity and nostalgia at 40%, insomnia and photosynthesis at 44% |
| Easiest words | tree at 95%, boat and fish at 90% |
| Whose drawings get guessed more? | the AI's, 84% against 75%, with fewer strokes. The AI always picks the shortest word offered, which is usually the easy one |
| What does a correct AI guess cost? | about 4,230 tokens, counting the wrong guesses before it |

## The dashboard

![The dashboard, showing a run of the load generator's simulated games](docs/dashboard.png)

*The numbers above come from a minute of the load generator's simulated games, not real
players.*

[DashboardServer](doodle-analytics/src/main/java/com/ministream/dashboard/DashboardServer.java)
serves one page and one JSON endpoint, `/api/dashboard`, which the page polls every 5 seconds.
It shows the active rooms and players, the AI's accuracy, latency, and token cost, AI against
human guessers and drawers, the hardest and easiest words, and the words the AI misses most
compared with all players.

- It opens the SQLite file read only, and only once it exists. A reader that creates the file
  while a job's sink is creating it can make SQLite treat the sink's file as moved, so the
  dashboard waits for the analytics job to make it.
- Blue always means AI and orange always means human, from a palette checked for color
  blindness, and charts about every player use a neutral gray so blue never gets read as AI
  by mistake. Every chart has a table view, a hover tooltip, and a dark mode with its own
  colors. Charts are drawn at their real width, so the text stays readable on a phone.
- It is plain HTML, SVG, and JavaScript with no libraries, so it works offline.
- `--snapshot dashboard.json` writes the JSON once and exits, for a page that should show the
  results when nothing is running.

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

Then run the cleaning job, which reads `raw-events` and keeps the clean topics up to date. It
takes `--parallelism`, `--bounded`, and `--checkpoint-dir` like the other jobs.

```bash
java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.jobs.CleaningJob \
  --broker localhost:9092 --parallelism 4 --checkpoint-dir ./checkpoints/cleaning
```

Then run the analytics job, which writes every table into one SQLite file.

```bash
java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.jobs.AnalyticsJob \
  --broker localhost:9092 --parallelism 4 --sqlite analytics.db --checkpoint-dir ./checkpoints/analytics
```

Then start the dashboard and open http://localhost:8095.

```bash
java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.dashboard.DashboardServer \
  --sqlite analytics.db --port 8095
```

The word stats job is the first job written for the engine, kept as a small example that reads
`raw-events` directly. It prints each window's result and writes it to the `word-stats`
topic. Leave off `--bounded` to keep it running on live data.

```bash
java -cp doodle-analytics/target/doodle-analytics.jar com.ministream.jobs.WordStatsJob \
  --broker localhost:9092 --parallelism 4 --window-seconds 60 --bounded
```

Add `--sqlite analytics.db` to also write every result into a SQLite table. Add
`--checkpoint-dir ./checkpoints` to checkpoint every 2 seconds. If the directory already
has checkpoints, the job carries on from the latest one, so killing it and running the same
command again picks up where it left off.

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

The stream engine tests cover map, filter, and flatMap, keys staying on one subtask, rebalancing,
backpressure from a slow sink, a failing function failing the job, cancelling, timers, watermarks
following the slowest partition, idleness, and windows run both by hand and through the whole
engine. The window tests step the watermark by hand to check firing, late firings, the late data
side output, session merging, and that window state is freed. The connector tests run jobs
against a real broker in bounded and endless mode. The word stats test runs the load generator
through the gateway and checks that the job's per word totals match the topic exactly.
The checkpoint tests check that checkpoints complete and old ones are deleted, that a job failed
on purpose part way through restarts from a checkpoint and still counts every record exactly
once, that a stopped job resumes from its checkpoint when started again, that a job without
checkpoints starts over or gives up, and that restoring with a different parallelism is refused.
The keyed state tests cover state kept per key, time to live and the cleanup sweep, timers per
key, snapshots, and running totals that come out exactly right across a failure. The join tests
cover the bounds in both arrival orders, buffers emptying as the watermark moves, late records,
snapshots, a parallel join across a failure checked against a brute force join, and the error
for state that cannot be serialized. The SQLite tests check that writing a key again updates its
row, that rows not committed by a checkpoint roll back, that a live job commits the end of a
burst while its input is quiet, and that the word stats table matches the expected totals.
Another broker test drops every connection while a consumer is reading and checks that it
carries on. The cleaning tests check routing, dropping repeats, payload rules, and normalizing
on handmade events, and run the load generator with repeats through the gateway, broker, and
cleaning job to check that every distinct event lands exactly once in the right topic. With the
repeat check switched off on purpose, both tests fail. The analytics test runs the whole pipeline,
load generator, gateway, broker, cleaning job, and analytics job, and checks all six tables
against answers worked out by brute force from the clean topics, including the distinct rooms in
every sliding window and every AI guess scored through the join. The dashboard tests check that
it waits without creating the database, that its JSON adds up the job's real tables correctly,
and that a snapshot can be written.
