package kafkalitekraft.raft.messages;

import com.tickloom.ProcessId;

/**
 * Pull-based KRaft Fetch RPC (KIP-500).
 *
 * <p>Replaces Raft's push-based {@code AppendEntries} AND ZooKeeper's push-based
 * {@code UpdateMetadata}/{@code LeaderAndIsr}:
 * <ul>
 *   <li><b>Controller voters ({@code isVoter = true}):</b> pull uncommitted &amp; committed entries
 *       from the leader; fetching at {@code fetchOffset} acknowledges that entries up to
 *       {@code fetchOffset - 1} are durable on disk, allowing the leader to advance the
 *       high watermark ({@code commitIndex}).</li>
 *   <li><b>Broker observers ({@code isVoter = false}):</b> pull committed metadata records
 *       ({@code index <= highWatermark}) to keep their local {@code MetadataImage} and
 *       {@code ReplicaManager} in sync.</li>
 * </ul>
 */
public record KRaftFetchRequest(
        ProcessId replicaId,
        int epoch,
        int fetchOffset,
        int lastFetchedEpoch,
        boolean isVoter
) {
}
