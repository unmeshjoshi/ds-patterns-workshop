package kafkalitekraft.raft.messages;

/** RequestVote RPC response. */
public record RequestVoteResponse(
        int epoch,
        boolean voteGranted
) {
}
