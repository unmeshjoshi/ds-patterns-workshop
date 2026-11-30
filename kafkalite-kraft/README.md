# kafkalite-kraft

Pull-based KRaft (KIP-500) counterpart to [kafkalite](../kafkalite). Both modules live side by side so you can compare Kafka's ZooKeeper control plane against its Raft-based metadata log. The class-by-class bridge to Apache Kafka is in [MAPPING.md](MAPPING.md).

`kafkalite-kraft` depends on `:kafkalite` and reuses its data plane (`Partition`, `Log`, `ReplicaManager`, `ReplicaAssigner`, `ProduceRequest`, `FetchRequest`). Only the control plane changes.

## ZooKeeper vs KRaft in this repo

| Concern | `kafkalite` (ZooKeeper) | `kafkalite-kraft` (KRaft) |
|---|---|---|
| Consistent core | Embedded ZooKeeper + `ZkClient` | 3-node `ControllerServer` quorum backed by `KafkaRaftClient` |
| Broker liveness | Ephemeral `/brokers/ids/<id>` znodes | Periodic `BrokerHeartbeatRequest` with tick-based lease expiry (`FenceBrokerRecord`) |
| Controller epoch | `/controller_epoch` znode incremented via `ZooKeeper.multi` | Raft term (`currentEpoch`), incremented on every election |
| Metadata propagation | Controller pushes `UpdateMetadata` and `LeaderAndIsr` | Standby controllers and brokers pull `__cluster_metadata` through `KafkaRaftClient` |
| Durability & simulation | Real ZooKeeper threads and sockets | Synchronous `quorum-state` + `metadata.log` (`FileChannel`), single-threaded deterministic ticks |

## Code layout

- [`KafkaRaftClient`](src/main/java/kafkalitekraft/raft/KafkaRaftClient.java), [`KafkaMetadataLog`](src/main/java/kafkalitekraft/raft/KafkaMetadataLog.java), and [`RaftClientListener`](src/main/java/kafkalitekraft/raft/RaftClientListener.java) implement the pull-based Raft engine shared by controllers and brokers. In voter mode, `KafkaRaftClient` persists `quorum-state` (`currentEpoch`, `votedFor`) and `metadata.log` synchronously via `FileChannel`, runs elections (`RequestVoteRequest`), announces leadership (`BeginQuorumEpochRequest`), and replicates entries via `KRaftFetchRequest(isVoter = true)`. In observer mode (on brokers), it never votes and pulls committed entries via `KRaftFetchRequest(isVoter = false)`, delivering them through `RaftClientListener#handleCommit`.
- [`QuorumController`](src/main/java/kafkalitekraft/controller/QuorumController.java) and [`ControllerServer`](src/main/java/kafkalitekraft/controller/ControllerServer.java) separate controller state from Raft consensus. `QuorumController` handles `RegisterBroker`, `BrokerHeartbeat`, heartbeat lease fencing, partition failover, and `CreateTopic` by calling `raftClient.scheduleAppend(...)` and updating `MetadataImage` on `handleCommit`. `ControllerServer` is the TickLoom `Replica` that wires `KafkaRaftClient` (voter mode) to `QuorumController`.
- [`MetadataRecord`](src/main/java/kafkalitekraft/metadata/MetadataRecord.java) and [`MetadataImage`](src/main/java/kafkalitekraft/metadata/MetadataImage.java) define the records written to `__cluster_metadata` (`NoOpRecord`, `RegisterBrokerRecord`, `FenceBrokerRecord`, `TopicRecord`, `PartitionRecord`) and the cluster state built by applying them in offset order.
- [`KRaftBrokerServer`](src/main/java/kafkalitekraft/server/KRaftBrokerServer.java) runs `KafkaRaftClient` in observer mode, registers with `RegisterBrokerRequest`, renews its lease with `BrokerHeartbeatRequest`, reconciles `MetadataImage` and `ReplicaManager` as committed records arrive, and serves `Produce` and `Fetch` traffic.
- [`KRaftAdminClient`](src/main/java/kafkalitekraft/client/KRaftAdminClient.java) sends `CreateTopic`, `Produce`, and `Fetch` requests in tests.

## Running the tests

```bash
./gradlew :kafkalite-kraft:test
```

To run both the ZooKeeper and KRaft modules together:

```bash
./gradlew :kafkalite:test :kafkalite-kraft:test
```

Test suites:

- [`KRaftQuorumTest`](src/test/java/kafkalitekraft/raft/KRaftQuorumTest.java) tests leader election, pull-based commit advancement, controller crash, higher-epoch failover, and recovery from `quorum-state` and `metadata.log`.
- [`KRaftClusterTest`](src/test/java/kafkalitekraft/demo/KRaftClusterTest.java) runs 3 controllers and 3 brokers in one TickLoom `Cluster` with no ZooKeeper. It covers broker registration and metadata pull convergence, `CreateTopic` followed by `Produce`/`Fetch` replication and high-watermark advancement, and heartbeat timeout fencing with automatic partition leader failover.

## Deliberate omissions

This module leaves out log snapshots (`FetchSnapshot`), metadata log compaction, `AlterPartition` ISR reporting, and dynamic voter reconfiguration (KIP-853).
