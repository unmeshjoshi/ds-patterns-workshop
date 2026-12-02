# Design Patterns of Distributed Systems: workshop code

Small, runnable models of the systems covered in the workshop. Every demo shown on screen is in this repo and runs locally in seconds.

This checkout holds: Cassandra, Delta Lake, Kafka, kafkalite-kraft, MinIO, Parquet, Spark and Kubernetes

Companion code for the *Design Patterns of Distributed Systems* workshop based on the book [*Patterns of Distributed Systems*](https://martinfowler.com/books/patterns-distributed.html).

## Run it

```bash
make demos          # list every demo that exists in this checkout
make demo-2.2       # run one — "Two controllers at once"
make test           # run everything
```

Requirements: JDK 21 and, if `kubelite` is present, Go 1.23. You do not need Docker, a cluster, or a cloud account because ZooKeeper and etcd run embedded in-process.

The first run downloads dependencies and takes a couple of minutes. Subsequent demo runs finish in seconds because the simulated clock avoids waiting on wall-clock time.

## What you are looking at

Each directory models one real system and is named for it: `cassandralite`, `deltalite`, `kafkalite`, `kafkalite-kraft`, `objectstorelite`, `parquetlite`, `sparklite`, `kubelite`.

Two rules shaped these models:

- Fidelity: class names, package layout, and responsibilities mirror upstream, including the large classes. `ZookeeperClient` is big because `kafka.zk.KafkaZkClient` is big. Each system has a `MAPPING.md` that maps classes to the upstream source and lists deliberate divergences. Open one next to the real source to compare the structure.
- Everything runs: there are no stubs or unfinished exercises. Where a failure mode is the lesson, the code triggers the failure on purpose in paired tests like:

```java
@Test void withoutEpochFencing_staleControllerOverwritesAssignments() { … }
@Test void withEpochFencing_staleControllerIsRejected()               { … }
```

Run the first test to see the failure, then run the second to see the fix.

## Poke at it

Demos print offsets, counts, bytes transferred, and which node handled each step. Several include a `TRY IT` comment naming a constant you can edit:

```java
// TRY IT: change ROW_GROUP_SIZE to 1024 or 2048 to see the RDD partition count change!
```

Change the constant and re-run to observe the new behaviour; test results are never cached.

`DEMOS.md` maps each demo to its slide.

## If something goes red

Most tests are deterministic and do not flake. Two tests run against real embedded ZooKeeper and etcd on wall-clock time instead of the simulated clock:

- `Demo_6_1_HighWatermark`
- `TestListWatch_RetryBehavior` in `kubelite`

If either fails, re-run it. Any other failure is worth reporting.

## Reading order

After the workshop, start with the smallest system that caught your interest. `cassandralite` is about 16 files and covers gossip and failure detection. `kafkalite` is the largest and maps most directly to upstream. Each module is small enough to read in an afternoon.
