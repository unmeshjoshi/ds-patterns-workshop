package kafkalitekraft.demo;

import com.tickloom.ProcessId;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.testkit.Cluster;
import kafkalite.api.FetchIsolation;
import kafkalite.api.FetchResponse;
import kafkalite.api.Message;
import kafkalite.api.ProduceResponse;
import kafkalite.common.Config;
import kafkalite.common.TopicAndPartition;
import kafkalite.partition.Partition;
import kafkalitekraft.client.KRaftAdminClient;
import kafkalitekraft.controller.ControllerServer;
import kafkalitekraft.controller.messages.CreateTopicResponse;
import kafkalitekraft.server.KRaftBrokerServer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end KRaft cluster tests running 3 {@link ControllerServer}s and 3 {@link KRaftBrokerServer}s
 * in a single deterministic TickLoom {@link Cluster} — zero ZooKeeper, zero background threads.
 */
class KRaftClusterTest {

    private static final ProcessId CTRL_1 = ProcessId.of("controller-1");
    private static final ProcessId CTRL_2 = ProcessId.of("controller-2");
    private static final ProcessId CTRL_3 = ProcessId.of("controller-3");
    private static final List<ProcessId> CONTROLLERS = List.of(CTRL_1, CTRL_2, CTRL_3);

    private static final ProcessId BROKER_1 = ProcessId.of("broker-1");
    private static final ProcessId BROKER_2 = ProcessId.of("broker-2");
    private static final ProcessId BROKER_3 = ProcessId.of("broker-3");
    private static final List<ProcessId> BROKERS = List.of(BROKER_1, BROKER_2, BROKER_3);

    private static final List<ProcessId> ALL_NODES = Stream.concat(CONTROLLERS.stream(), BROKERS.stream()).toList();

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Brokers register with active KRaft controller and pull metadata log to converge without ZooKeeper")
    void brokersRegisterAndConvergeViaMetadataPull() throws Exception {
        try (Cluster cluster = buildCluster(40)) {
            cluster.tickUntil(cluster::areAllNodesInitialized);

            // All 3 brokers discover the Raft leader, register, and pull RegisterBrokerRecords
            cluster.tickUntil(() -> BROKERS.stream()
                    .allMatch(id -> cluster.<KRaftBrokerServer>getNode(id).aliveBrokerIds().equals(Set.of(1, 2, 3))));

            ControllerServer leader = findLeader(cluster);
            assertEquals(Set.of(1, 2, 3), leader.metadataImage().aliveBrokerIds());
            for (ProcessId brokerId : BROKERS) {
                KRaftBrokerServer broker = cluster.getNode(brokerId);
                assertTrue(broker.isRegistered());
                assertEquals(Set.of(1, 2, 3), broker.aliveBrokerIds());
                assertEquals(leader.id, broker.knownLeader());
            }
        }
    }

    @Test
    @DisplayName("CreateTopic appends to __cluster_metadata; brokers pull assignments and replicate Produce/Fetch")
    void topicCreationAndProduceFetchReplication() throws Exception {
        try (Cluster cluster = buildCluster(40)) {
            cluster.tickUntil(cluster::areAllNodesInitialized);
            cluster.tickUntil(() -> BROKERS.stream()
                    .allMatch(id -> cluster.<KRaftBrokerServer>getNode(id).aliveBrokerIds().equals(Set.of(1, 2, 3))));

            ControllerServer leader = findLeader(cluster);
            KRaftAdminClient client = cluster.newClient(ProcessId.of("admin-client"), KRaftAdminClient::new);
            cluster.tickUntil(cluster::areAllNodesInitialized);

            // 1. Create topic "orders" with 3 partitions, RF=2 via active KRaft controller
            TickCompletableFuture<CreateTopicResponse> createFuture =
                    client.createTopic(leader.id, "orders", 3, 2);
            CreateTopicResponse createResp = cluster.tickUntilComplete(createFuture);
            assertTrue(createResp.success(), "CreateTopic should succeed: " + createResp.error());

            // 2. Brokers pull TopicRecord + PartitionRecords from __cluster_metadata (no LeaderAndIsr push!)
            TopicAndPartition orders0 = new TopicAndPartition("orders", 0);
            cluster.tickUntil(() -> BROKERS.stream()
                    .allMatch(id -> cluster.<KRaftBrokerServer>getNode(id).getLeaderFor(orders0) > 0));

            int leaderBrokerId = cluster.<KRaftBrokerServer>getNode(BROKER_1).getLeaderFor(orders0);
            ProcessId leaderBrokerProcess = ProcessId.of("broker-" + leaderBrokerId);
            KRaftBrokerServer leaderBroker = cluster.getNode(leaderBrokerProcess);
            assertTrue(leaderBroker.getPartition(orders0).isLeader());

            // 3. Produce a record to the partition leader
            Message record = new Message(
                    "order-1".getBytes(StandardCharsets.UTF_8),
                    "amount=42".getBytes(StandardCharsets.UTF_8)
            );
            ProduceResponse prodResp = cluster.tickUntilComplete(client.produce(leaderBrokerProcess, orders0, record));
            assertEquals(1L, prodResp.offset());

            // 4. Wait for follower to pull the data record and advance high watermark on leader
            cluster.tickUntil(() -> {
                Partition p = leaderBroker.getPartition(orders0);
                return p != null && p.highWatermark() >= 1;
            });

            // 5. Consumer fetch with HIGH_WATERMARK returns the committed record
            FetchResponse fetchResp = cluster.tickUntilComplete(
                    client.fetch(leaderBrokerProcess, orders0, 1L, FetchIsolation.HIGH_WATERMARK));
            assertEquals(1, fetchResp.messages().size());
            assertEquals("amount=42", fetchResp.messages().get(0).valueAsString());
        }
    }

    @Test
    @DisplayName("Missed broker heartbeats trigger FenceBrokerRecord and partition leader failover")
    void brokerHeartbeatExpiryFencesBrokerAndFailsOverLeader() throws Exception {
        try (Cluster cluster = buildCluster(25)) {
            cluster.tickUntil(cluster::areAllNodesInitialized);
            cluster.tickUntil(() -> BROKERS.stream()
                    .allMatch(id -> cluster.<KRaftBrokerServer>getNode(id).aliveBrokerIds().equals(Set.of(1, 2, 3))));

            ControllerServer leader = findLeader(cluster);
            KRaftAdminClient client = cluster.newClient(ProcessId.of("admin-client"), KRaftAdminClient::new);
            cluster.tickUntil(cluster::areAllNodesInitialized);

            CreateTopicResponse createResp = cluster.tickUntilComplete(
                    client.createTopic(leader.id, "payments", 1, 2));
            assertTrue(createResp.success());

            TopicAndPartition payments0 = new TopicAndPartition("payments", 0);
            cluster.tickUntil(() -> BROKERS.stream()
                    .allMatch(id -> cluster.<KRaftBrokerServer>getNode(id).getLeaderFor(payments0) > 0));

            int initialLeaderId = cluster.<KRaftBrokerServer>getNode(BROKER_1).getLeaderFor(payments0);
            ProcessId failedBroker = ProcessId.of("broker-" + initialLeaderId);

            // Isolate the partition leader broker so its heartbeats stop reaching the controller
            cluster.isolateProcess(failedBroker);

            // Controller detects heartbeat timeout -> appends FenceBrokerRecord + new PartitionRecord
            cluster.tickUntil(() -> leader.metadataImage().isFenced(initialLeaderId));

            // Surviving brokers pull the updated metadata and elect a new leader for payments-0
            List<ProcessId> survivors = BROKERS.stream().filter(id -> !id.equals(failedBroker)).toList();
            cluster.tickUntil(() -> survivors.stream().allMatch(id -> {
                KRaftBrokerServer b = cluster.getNode(id);
                int newLeader = b.getLeaderFor(payments0);
                return newLeader > 0 && newLeader != initialLeaderId && !b.aliveBrokerIds().contains(initialLeaderId);
            }));

            int newLeaderId = cluster.<KRaftBrokerServer>getNode(survivors.get(0)).getLeaderFor(payments0);
            assertNotEquals(initialLeaderId, newLeaderId);
            KRaftBrokerServer newLeaderBroker = cluster.getNode(ProcessId.of("broker-" + newLeaderId));
            assertTrue(newLeaderBroker.getPartition(payments0).isLeader(),
                    "Surviving replica must be promoted to leader after pulling PartitionRecord");
        }
    }

    private Cluster buildCluster(int brokerSessionTimeoutTicks) throws Exception {
        return new Cluster()
                .withProcessIds(ALL_NODES)
                .useSimulatedNetwork()
                .build((peerIds, params) -> {
                    if (CONTROLLERS.contains(params.id())) {
                        Path controllerDir = tempDir.resolve(params.id().name());
                        return new ControllerServer(
                                peerIds, CONTROLLERS, params, controllerDir, 20, brokerSessionTimeoutTicks);
                    }
                    int brokerId = Integer.parseInt(params.id().name().substring("broker-".length()));
                    Path logDir = tempDir.resolve(params.id().name());
                    Config config = new Config(brokerId, "localhost", 9090 + brokerId, "", List.of(logDir.toString()));
                    return new KRaftBrokerServer(peerIds, CONTROLLERS, params, config);
                })
                .start();
    }

    private ControllerServer findLeader(Cluster cluster) {
        return CONTROLLERS.stream()
                .map(id -> cluster.<ControllerServer>getNode(id))
                .filter(ControllerServer::isLeader)
                .findFirst()
                .orElseThrow();
    }
}
