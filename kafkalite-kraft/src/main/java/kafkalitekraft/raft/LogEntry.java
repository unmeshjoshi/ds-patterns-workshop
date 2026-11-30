package kafkalitekraft.raft;

import kafkalitekraft.metadata.MetadataRecord;

/**
 * One entry in the replicated {@code __cluster_metadata} Raft log.
 *
 * @param index     1-based position in the log (0 is the sentinel entry)
 * @param term      Raft term / KRaft controller epoch when entry was appended by the leader
 * @param record    Cluster metadata record carried by this entry
 * @param clientKey Optional correlation key for replying to the client once committed
 */
public record LogEntry(
        int index,
        int term,
        MetadataRecord record,
        String clientKey
) {
    public LogEntry(int index, int term, MetadataRecord record) {
        this(index, term, record, null);
    }
}
