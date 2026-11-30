package kafkalitekraft.raft.messages;

import com.tickloom.ProcessId;

/**
 * KIP-500 BeginQuorumEpoch RPC: sent by a newly elected leader to voters so followers
 * immediately learn the new leader and epoch and begin pulling via {@link KRaftFetchRequest}.
 */
public record BeginQuorumEpochRequest(
        int leaderEpoch,
        ProcessId leaderId
) {
}
