# Restart and replay checks

Run `./gradlew :gateway:test` with JDK 21 and Docker. Testcontainers starts
PostgreSQL 16 and Kafka 3.8. No Redis, video, inference server or camera is used.
The PR workflow preserves JUnit XML with the restart traces and load summaries.

## Two-JVM demo

From the repository root, run `python3 gateway/scripts/demo_recovery.py`.
This reruns just the process-kill cases and prints their evidence. Use JDK 21,
Gradle 8.10.2 or the repository wrapper, Python 3 and a running Docker daemon.

The parent starts two gateway JVMs with the simulator and camera sources
disabled. It waits for Kafka to assign one partition to each, then sends a
single synthetic track on partition 0. A test-only listener wrapper pauses
the owner after the writes, either inside the PostgreSQL transaction or after
it commits. The parent checks visibility on a separate connection and verifies
that the consumer group has not advanced. It then forcibly kills that JVM.
The other JVM must receive the same source ID at offset 0 after a rebalance,
complete the normal track listener, and commit offset 1.

| Expected evidence | Before commit | After commit |
| --- | ---: | ---: |
| Receipts visible at the pause | 0 | 1 |
| Committed offset after replay | 1 | 1 |
| Successful receipts after replay | 1 | 1 |
| Incidents and observations after replay | 1 each | 1 each |

The trace includes both process IDs and the measured milliseconds from the
kill request through broker confirmation of the survivor's commit. The Kafka
session timeout is 10 seconds in these workers. Both JVMs run on the same
host. The test leaves Kafka and PostgreSQL running throughout the failure.

## Controlled load in one JVM

Each load case uses two Kafka consumers in one group, two partitions and
one fixed stream on partition 0. The owner processes a generated track and
closes without committing the Kafka offset. The first case rolls back the
database transaction after the writes. The second commits it. The surviving
consumer must receive the same offset and produce exactly one effect. These
are controlled rollback and consumer-close tests in one JVM. They do not
simulate a host crash, network partition or broker failure.

Each case then adds 99 acknowledged sends with distinct IDs. The test compares
all 100 IDs against committed receipts, checks one incident with 100 observations
and reports final committed lag. A failed send fails the test. No camera permits
are involved. Recovery time runs from closing the owner until the replay
transaction returns. Nearest-rank p95 and p99 cover send initiation through
database completion, including the initial replay and time queued while the
remaining burst is published. Compare only runs of this fixture. The historical
444-alert live result and dashboard latency targets are separate.

Other tests cover duplicate and concurrent writes, camera counter reuse,
zero or multiple detections, event-time boundaries, malformed simulation
input, retry exhaustion and the following good record. The failure fixture
expects one FAILED and one PROCESSED outcome. The test database is ephemeral.
For an equivalent retained run, reconcile the receipts by topic and check
counts separately to avoid multiplying rows.

```sql
SELECT topic, outcome, count(*), count(DISTINCT source_id)
FROM frame_receipts
WHERE topic IN ('before-commit', 'after-commit', 'jvm-before-commit', 'jvm-after-commit', 'durable-failure')
GROUP BY topic, outcome ORDER BY topic, outcome;

SELECT camera_id, count(*) AS incidents, sum(detection_count) AS observations
FROM incidents
WHERE camera_id IN ('before-commit', 'after-commit', 'jvm-before-commit', 'jvm-after-commit', 'durable-failure')
GROUP BY camera_id;
```

## Upgrading a V1 database

V2 adds an empty receipt table and an incident lookup index. Existing rows
keep their original timestamps and counts. V1 recorded aggregate counts
and endpoint frame numbers, which cannot reconstruct source IDs or Kafka
offsets. **Replaying an already applied V1 record can count it again or open
another incident.** The upgrade test starts with two observations. Replaying
the old record twice after migration gives counts of three, then three.
Only the first delivery under V2 creates a receipt.

1. Check actual topic retention before the maintenance window. The demo
   config requests 60 seconds. Allow enough time for draining, migration,
   index creation and recovery. Pause capture and simulation publishers.
2. Drain V1 workers and verify outstanding inference and database writes
   have finished. V1 could commit offsets early, so zero lag alone cannot
   prove completion. Stop all V1 workers, back up the database and record
   the consumer group, topic, committed next offsets and log end offsets
   for every partition. Reconcile any uncertain deliveries before resuming.
3. Apply Flyway V2 with writers stopped. Check existing incidents against
   the backup and confirm the receipt table starts empty. Resume only V2
   workers using the same group and verified offsets, then resume publishing.
   Avoid group resets or mixed V1/V2 writers. A missing or expired group
   offset can trigger replay from the earliest retained record.
4. Keep receipts through every supported replay window, including archived
   inputs. V2 has no automatic receipt deletion. Restore receipts and
   incidents together and reconcile Kafka offsets before resuming a restore.
   Isolate historical reprocessing in a separate database until reconciled.

## Operational limits

- Each camera capture or simulated Kafka event gets a UUID. Preserve the
  `sourceId` header on republish. Legacy records fall back to topic, partition
  and offset, which only identifies replays within the original topic lifetime.
  Recreating the topic under the same name can reuse those legacy keys.
- With record acknowledgments and auto-commit disabled, both listeners finish
  processing synchronously. Spring Kafka retries ordinary exceptions twice at
  250 ms intervals. Its fatal exceptions may go directly to recovery. Recovery
  stores the exception type and Kafka coordinates without retaining image bytes.
  A failed recovery write propagates for redelivery. FAILED is terminal for that
  ID. Recovery cannot restore records expired by the demo topic's 60-second
  retention. Size retention for the expected outage and backlog before use.
- PostgreSQL advisory locks serialize each camera and label across worker
  instances. A capture joins the most recently updated open incident whose
  latest capture is within 15 seconds in either direction, endpoints included.
  Late captures never move the latest timestamp backward. Older observations
  outside all such windows open a separate incident. Windows do not merge.
- Inference can repeat. PostgreSQL receipt and incident writes are atomic.
  WebSocket delivery happens after commit and can be lost during a restart.
  Each worker suppresses repeat corroborations for 1.5 seconds, evicting
  expired entries on the next alert and the oldest entry above 4,096 IDs.
  Eviction or a worker switch may allow an extra dashboard update.
  The direct simulation dashboard bypasses this pipeline.
