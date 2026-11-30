package kafkalitekraft.raft;

/**
 * Server states in KRaft / Raft.
 *
 * <ul>
 *   <li>{@code FOLLOWER -> CANDIDATE} (election timeout)</li>
 *   <li>{@code CANDIDATE -> LEADER} (receives majority votes from voter quorum)</li>
 *   <li>{@code CANDIDATE -> FOLLOWER} (discovers current leader or higher epoch/term)</li>
 *   <li>{@code LEADER -> FOLLOWER} (discovers server with higher epoch/term)</li>
 * </ul>
 */
public enum RaftState {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
