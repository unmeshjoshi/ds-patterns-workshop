package kafkalitekraft.raft.messages;

import com.tickloom.ProcessId;
import kafkalitekraft.raft.LogEntry;

import java.util.List;

/**
 * Response to {@link KRaftFetchRequest}.
 *
 * <ul>
 *   <li>If {@code notLeader}: caller should redirect fetches to {@code leaderId} (if non-null).</li>
 *   <li>If {@code diverging}: follower's {@code (fetchOffset - 1, lastFetchedEpoch)} did not match
 *       the leader's log; follower truncates its log to {@code truncateToIndex} and retries.</li>
 *   <li>Otherwise: {@code entries} contains log entries starting at {@code fetchOffset}, and
 *       {@code highWatermark} is the leader's current committed offset.</li>
 * </ul>
 */
public record KRaftFetchResponse(
        int epoch,
        ProcessId leaderId,
        int highWatermark,
        boolean notLeader,
        boolean diverging,
        int truncateToIndex,
        List<LogEntry> entries
) {
    public KRaftFetchResponse {
        entries = entries == null ? List.of() : List.copyOf(entries);
    }

    public static KRaftFetchResponse notLeader(int epoch, ProcessId leaderId, int highWatermark) {
        return new KRaftFetchResponse(epoch, leaderId, highWatermark, true, false, -1, List.of());
    }

    public static KRaftFetchResponse diverging(int epoch, ProcessId leaderId, int highWatermark, int truncateToIndex) {
        return new KRaftFetchResponse(epoch, leaderId, highWatermark, false, true, truncateToIndex, List.of());
    }

    public static KRaftFetchResponse ok(int epoch, ProcessId leaderId, int highWatermark, List<LogEntry> entries) {
        return new KRaftFetchResponse(epoch, leaderId, highWatermark, false, false, -1, entries);
    }
}
