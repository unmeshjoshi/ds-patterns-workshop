package kafkalitekraft.raft;

import com.tickloom.ProcessId;

/**
 * Mirrors {@code org.apache.kafka.raft.LeaderAndEpoch}: the current quorum leader (if known)
 * and its Raft epoch (term).
 */
public record LeaderAndEpoch(ProcessId leaderId, int epoch) {

    public static final LeaderAndEpoch UNKNOWN = new LeaderAndEpoch(null, 0);

    public boolean isLeader(ProcessId nodeId) {
        return leaderId != null && leaderId.equals(nodeId);
    }
}
