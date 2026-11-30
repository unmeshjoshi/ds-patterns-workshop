package kafkalitekraft.raft;

import kafkalitekraft.metadata.MetadataRecord;

/**
 * Mirrors {@code org.apache.kafka.raft.RaftClient.Listener}: the boundary between
 * {@link KafkaRaftClient} (consensus and metadata log replication) and application state machines
 * ({@link kafkalitekraft.controller.QuorumController} on controllers, and
 * {@link kafkalitekraft.server.KRaftBrokerServer} on brokers).
 */
public interface RaftClientListener {

    /** Called in offset order as each {@code __cluster_metadata} entry commits. */
    void handleCommit(int offset, int epoch, MetadataRecord record);

    /** Called whenever the observed quorum leader or epoch changes. */
    default void handleLeaderChange(LeaderAndEpoch leaderAndEpoch) {
    }
}
