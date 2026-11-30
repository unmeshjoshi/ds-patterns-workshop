package kafkalitekraft.raft.messages;

/** Response to {@link BeginQuorumEpochRequest}. */
public record BeginQuorumEpochResponse(
        int epoch,
        boolean accepted
) {
}
