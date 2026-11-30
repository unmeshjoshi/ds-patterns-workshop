# kafkalite-kraft to Apache Kafka (KRaft)

Bridge from this module to the Apache Kafka KRaft (KIP-500) source tree. Every class in `kafkalite-kraft` appears below. Data-plane classes reused from `:kafkalite` (`ReplicaManager`, `Partition`, `Log`, `Broker`, `ReplicaAssigner`, `Produce*`, `Fetch*`) are mapped in [../kafkalite/MAPPING.md](../kafkalite/MAPPING.md).

Upstream reference: [apache/kafka](https://github.com/apache/kafka) (`raft/`, `metadata/`, `core/src/main/scala/kafka/server/`).

## Classes

| kafkalite-kraft | Apache Kafka | Notes |
|---|---|---|
| `kafkalitekraft.raft.KafkaRaftClient` | `org.apache.kafka.raft.KafkaRaftClient` | Pull-based Raft engine running on both controllers (voter mode) and brokers (observer mode). Owns elections, `BeginQuorumEpoch`, `KRaftFetch`, `commitIndex`, and listener delivery. |
| `kafkalitekraft.raft.KafkaMetadataLog` | `kafka.raft.KafkaMetadataLog` + `org.apache.kafka.raft.QuorumStateStore` | Synchronous `FileChannel` storage for `quorum-state` (`epoch`, `votedFor`) and `metadata.log`, matching `kafkalite.log.Log`. |
| `kafkalitekraft.raft.RaftClientListener` | `org.apache.kafka.raft.RaftClient.Listener` | Callback boundary (`handleCommit`, `handleLeaderChange`) decoupling `KafkaRaftClient` from `QuorumController` and `KRaftBrokerServer`. |
| `kafkalitekraft.raft.LeaderAndEpoch` | `org.apache.kafka.raft.LeaderAndEpoch` | Current quorum leader and Raft epoch (term). |
| `kafkalitekraft.controller.ControllerServer` | `kafka.server.ControllerServer` | TickLoom `Replica` process that wires a voter `KafkaRaftClient` to `QuorumController`. |
| `kafkalitekraft.controller.QuorumController` | `org.apache.kafka.controller.QuorumController` | Active/standby controller state machine implementing `RaftClientListener`. Handles `RegisterBroker`, `BrokerHeartbeat`, lease fencing, partition failover, and `CreateTopic` via `raftClient.scheduleAppend(...)`. |
| `kafkalitekraft.metadata.MetadataRecord` | `org.apache.kafka.common.metadata.MetadataRecordType` | Sealed interface for records written to `__cluster_metadata`: `NoOpRecord`, `RegisterBrokerRecord`, `FenceBrokerRecord`, `TopicRecord`, `PartitionRecord`. |
| `kafkalitekraft.metadata.MetadataImage` | `org.apache.kafka.image.MetadataImage` | Materialized cluster view rebuilt by replaying committed records in offset order. Upstream splits this into `ClusterImage`, `TopicsImage`, and `MetadataDelta`. |
| `kafkalitekraft.server.KRaftBrokerServer` | `kafka.server.BrokerServer` + `kafka.server.BrokerLifecycleManager` + `org.apache.kafka.image.loader.MetadataLoader` + `kafka.server.metadata.BrokerMetadataPublisher` | Runs `KafkaRaftClient` in observer mode, registers with the active controller, sends heartbeats, and reconciles `MetadataImage` and `ReplicaManager` on `handleCommit`. |
| `kafkalitekraft.client.KRaftAdminClient` | `org.apache.kafka.clients.admin.KafkaAdminClient` (+ producer/consumer) | Test client for `CreateTopic`, `Produce`, and `Fetch` over TickLoom. |
| `kafkalitekraft.raft.RaftState` | `org.apache.kafka.raft.QuorumState` | `FOLLOWER`, `CANDIDATE`, `LEADER`. Upstream models each role as a separate state object (`FollowerState`, `CandidateState`, `LeaderState`, `UnattachedState`). |
| `kafkalitekraft.raft.LogEntry` | `org.apache.kafka.raft.Batch` / `Record` | Single entry `(index, term, record)` in the `__cluster_metadata` log. |
| `kafkalitekraft.raft.messages.KRaftMessageTypes` | `org.apache.kafka.common.protocol.ApiKeys` | Message type constants for `VOTE`, `BEGIN_QUORUM_EPOCH`, `FETCH`, `BROKER_REGISTRATION`, `BROKER_HEARTBEAT`, and `CREATE_TOPICS`. |
| `kafkalitekraft.raft.messages.RequestVoteRequest` / `RequestVoteResponse` | `org.apache.kafka.common.message.VoteRequestData` / `VoteResponseData` | KIP-500 `Vote` RPC with Raft §5.4.1 log up-to-date check. |
| `kafkalitekraft.raft.messages.BeginQuorumEpochRequest` / `BeginQuorumEpochResponse` | `org.apache.kafka.common.message.BeginQuorumEpochRequestData` / `BeginQuorumEpochResponseData` | Sent by a newly elected leader so standby voters learn the new leader and epoch immediately and start pulling. |
| `kafkalitekraft.raft.messages.KRaftFetchRequest` / `KRaftFetchResponse` | `org.apache.kafka.common.requests.FetchRequest` / `FetchResponse` (handled in `KafkaRaftClient#handleFetchRequest`) | Pull replication RPC shared by controller voters (`isVoter = true`, pulls uncommitted and committed entries and advances `commitIndex`) and broker observers (`isVoter = false`, pulls committed entries only). |
| `kafkalitekraft.controller.messages.RegisterBrokerRequest` / `RegisterBrokerResponse` | `org.apache.kafka.common.requests.BrokerRegistrationRequest` / `BrokerRegistrationResponse` | Appends `RegisterBrokerRecord` to `__cluster_metadata` and returns the assigned `brokerEpoch` (or `leaderId` redirect from a standby). |
| `kafkalitekraft.controller.messages.BrokerHeartbeatRequest` / `BrokerHeartbeatResponse` | `org.apache.kafka.common.requests.BrokerHeartbeatRequest` / `BrokerHeartbeatResponse` | Periodic lease renewal from broker to active controller. |
| `kafkalitekraft.controller.messages.CreateTopicRequest` / `CreateTopicResponse` | `org.apache.kafka.common.requests.CreateTopicsRequest` / `CreateTopicsResponse` | Appends `TopicRecord` and one `PartitionRecord` per partition, replying once the last record commits. |

## Metadata records

| kafkalite-kraft record | Upstream Kafka record | Replaces in ZooKeeper mode (`kafkalite`) |
|---|---|---|
| `MetadataRecord.NoOpRecord` | `NoOpRecord` | Leader no-op on election (Raft §8) |
| `MetadataRecord.RegisterBrokerRecord` | `RegisterBrokerRecord` | Ephemeral `/brokers/ids/<id>` + `UpdateMetadataRequest` |
| `MetadataRecord.FenceBrokerRecord` | `BrokerRegistrationChangeRecord` (fenced) / `UnregisterBrokerRecord` | ZooKeeper session expiration removing `/brokers/ids/<id>` |
| `MetadataRecord.TopicRecord` | `TopicRecord` | `/brokers/topics/<topic>` |
| `MetadataRecord.PartitionRecord` | `PartitionRecord` / `PartitionChangeRecord` | `/brokers/topics/<topic>` partition map + `LeaderAndIsrRequest` |

## Who talks to whom

| Role | `KafkaRaftClient` mode | Writes `__cluster_metadata` | Pulls `__cluster_metadata` | Sends heartbeats |
|---|---|---|---|---|
| Active `ControllerServer` | Voter (leader) | Yes (`QuorumController` calls `scheduleAppend`) | No (serves `KRaftFetchRequest`) | No (tracks broker lease timeouts) |
| Standby `ControllerServer` | Voter (follower) | No (redirects to `currentLeader`) | Yes, `isVoter = true` (counts toward commit quorum once durable) | No |
| `KRaftBrokerServer` | Observer | No | Yes, `isVoter = false` (committed entries only) | Yes, to active controller |

## Deliberate divergences

| What | Why |
|---|---|
| Synchronous `FileChannel` (`quorum-state` + `metadata.log`) instead of TickLoom's async `SimulatedFileSystem` + `BatchedLog`. | Matches `kafkalite.log.Log` and real Kafka's synchronous `log.flush(false)` on the Raft thread, keeping `KafkaRaftClient` free of async WAL callbacks while still testing crash recovery from disk. |
| Brokers start unfenced as soon as `RegisterBrokerRecord` commits. | Upstream registers brokers fenced and unfences them via `BrokerHeartbeat(wantFence = false)` after `MetadataLoader` catches up. |
| `FenceBrokerRecord` is a dedicated record type. | Upstream toggles a `fenced` field via `BrokerRegistrationChangeRecord`. A separate record makes broker fencing explicit in log dumps and tests. |
| No `FetchSnapshot`, metadata log compaction, `AlterPartition`, or dynamic voter reconfiguration (KIP-853). | Workshop tests keep small logs and fixed 3-node controller quorums. |
| Wire format is JSON over TickLoom's `MessageCodec`. | Same choice as `kafkalite`; the coordination protocol is the focus. |
| Data-plane partition offsets remain 1-based and inclusive (inherited from `kafkalite`). | `KRaftBrokerServer` reuses `kafkalite.cluster.ReplicaManager` and `kafkalite.partition.Partition` without changes. See [../kafkalite/MAPPING.md](../kafkalite/MAPPING.md) for the offset convention details. |

## Going deeper

- [KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)
- `org.apache.kafka.raft.KafkaRaftClient` (pull-based Raft replication and election)
- `org.apache.kafka.controller.QuorumController` (active controller state machine and broker heartbeat manager)
- `org.apache.kafka.image.MetadataImage` and `org.apache.kafka.image.loader.MetadataLoader` (broker metadata replay)
