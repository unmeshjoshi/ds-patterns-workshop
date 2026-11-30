package kafkalitekraft.raft.messages;

import com.tickloom.ProcessId;

/** RequestVote RPC (Raft §5.2 / KIP-500 Vote). */
public record RequestVoteRequest(
        int epoch,
        ProcessId candidateId,
        int lastLogIndex,
        int lastLogEpoch
) {
}
