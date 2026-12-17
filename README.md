# mini-stream

*Written with the help of Claude.*

A streaming ETL pipeline built from scratch in Java. It has a log broker modeled on
[Kafka](https://kafka.apache.org/) and, coming next, a stream processor modeled on
[Flink](https://flink.apache.org/). The data comes from live
[Doodle Room](https://github.com/dvdliu/Doodle-Room) Pictionary games, and the pipeline turns
it into game analytics like which words are hardest and how fast people guess.

The full plan and the roadmap are in [DESIGN.md](DESIGN.md).

## Status

| Part | State |
| --- | --- |
| Broker with segmented logs, offset index, crash recovery, retention, consumer offsets, long poll | done |
| Java producer, consumer, and admin client | done |
| Doodle Room event publisher and ingest gateway | next |
| Stream engine with windows, watermarks, and checkpointing | planned |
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
| Client | `client/*.java` | Batching producer, consumer with committed offsets, and an admin client |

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

## Running it

You need JDK 17 or newer and Maven 3.6 or newer.

```bash
mvn package
java -jar target/mini-stream.jar --port 9092 --data-dir ./data
```

Run `java -jar target/mini-stream.jar --help` for the other flags, which cover segment size,
retention, and fsync behavior.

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
resuming a consumer group, surviving a restart, long poll timing, error codes, and a consumer
recovering after retention deleted its position.
