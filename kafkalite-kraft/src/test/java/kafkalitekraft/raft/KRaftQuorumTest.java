package kafkalitekraft.raft;

import com.tickloom.ProcessId;
import com.tickloom.testkit.Cluster;
import kafkalitekraft.controller.ControllerServer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the pull-based KRaft quorum and crash recovery from {@link KafkaMetadataLog}.
 */
class KRaftQuorumTest {

    private static final ProcessId CTRL_1 = ProcessId.of("controller-1");
    private static final ProcessId CTRL_2 = ProcessId.of("controller-2");
    private static final ProcessId CTRL_3 = ProcessId.of("controller-3");
    private static final List<ProcessId> CONTROLLERS = List.of(CTRL_1, CTRL_2, CTRL_3);

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("Pull-based KRaft quorum elects one leader and commits leader no-op via Fetch")
    void electsSingleLeaderAndReplicatesViaPullFetch() throws Exception {
        try (Cluster cluster = new Cluster()
                .withProcessIds(CONTROLLERS)
                .useSimulatedNetwork()
                .build((peerIds, params) -> new ControllerServer(
                        peerIds, CONTROLLERS, params, tempDir.resolve(params.id().name()), 20))
                .start()) {

            cluster.tickUntil(cluster::areAllNodesInitialized);
            cluster.tickUntil(() -> leaderCount(cluster) == 1);

            ControllerServer leader = findLeader(cluster);
            // Followers pull the leader's no-op entry via KRaftFetchRequest; once durable on a majority,
            // commitIndex advances to >= 1 on all nodes.
            cluster.tickUntil(() -> CONTROLLERS.stream()
                    .allMatch(id -> cluster.<ControllerServer>getNode(id).commitIndex() >= 1));

            assertEquals(1, leaderCount(cluster));
            assertTrue(leader.currentEpoch() >= 1);
            for (ProcessId id : CONTROLLERS) {
                ControllerServer node = cluster.getNode(id);
                assertEquals(leader.currentEpoch(), node.currentEpoch());
                assertEquals(leader.commitIndex(), node.commitIndex());
            }
        }
    }

    @Test
    @DisplayName("Controller crash triggers higher-epoch election and recovers quorum-state + metadata.log from disk")
    void controllerCrashAndRestartRecoversFromDisk() throws Exception {
        try (Cluster cluster = new Cluster()
                .withProcessIds(CONTROLLERS)
                .useSimulatedNetwork()
                .build((peerIds, params) -> new ControllerServer(
                        peerIds, CONTROLLERS, params, tempDir.resolve(params.id().name()), 20))
                .start()) {

            cluster.tickUntil(cluster::areAllNodesInitialized);
            cluster.tickUntil(() -> leaderCount(cluster) == 1);
            cluster.tickUntil(() -> CONTROLLERS.stream()
                    .allMatch(id -> cluster.<ControllerServer>getNode(id).commitIndex() >= 1));

            ControllerServer firstLeader = findLeader(cluster);
            ProcessId firstLeaderId = firstLeader.id;
            int firstEpoch = firstLeader.currentEpoch();

            // Crash the active controller (wipes volatile state, preserves quorum-state and metadata.log on disk)
            cluster.crashNode(firstLeaderId);

            // Remaining 2 controllers elect a new leader in a strictly higher epoch
            cluster.tickUntil(() -> CONTROLLERS.stream()
                    .filter(id -> !id.equals(firstLeaderId))
                    .anyMatch(id -> cluster.<ControllerServer>getNode(id).isLeader()
                            && cluster.<ControllerServer>getNode(id).currentEpoch() > firstEpoch));

            ControllerServer secondLeader = CONTROLLERS.stream()
                    .filter(id -> !id.equals(firstLeaderId))
                    .map(id -> cluster.<ControllerServer>getNode(id))
                    .filter(ControllerServer::isLeader)
                    .findFirst()
                    .orElseThrow();

            assertNotEquals(firstLeaderId, secondLeader.id);
            assertTrue(secondLeader.currentEpoch() > firstEpoch,
                    "New controller epoch must be strictly greater than old epoch");

            // Restart the crashed controller — it recovers quorum-state + metadata.log in onStart() and catches up via Fetch
            cluster.restartNode(firstLeaderId);
            cluster.tickUntil(cluster::areAllNodesInitialized);
            cluster.tickUntil(() -> {
                ControllerServer recovered = cluster.getNode(firstLeaderId);
                return recovered.currentEpoch() == secondLeader.currentEpoch()
                        && recovered.commitIndex() >= secondLeader.commitIndex();
            });

            ControllerServer recovered = cluster.getNode(firstLeaderId);
            assertEquals(RaftState.FOLLOWER, recovered.raftState());
            assertEquals(secondLeader.id, recovered.currentLeader());
            assertEquals(secondLeader.commitIndex(), recovered.commitIndex());
        }
    }

    private long leaderCount(Cluster cluster) {
        return CONTROLLERS.stream()
                .map(id -> cluster.<ControllerServer>getNode(id))
                .filter(ControllerServer::isLeader)
                .count();
    }

    private ControllerServer findLeader(Cluster cluster) {
        return CONTROLLERS.stream()
                .map(id -> cluster.<ControllerServer>getNode(id))
                .filter(ControllerServer::isLeader)
                .findFirst()
                .orElseThrow();
    }
}
