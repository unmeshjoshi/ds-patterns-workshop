package objectstorelite.model;

import java.util.Objects;

/**
 * Encapsulates the erasure coding topology (K data shards and M parity shards).
 *
 * <p>In erasure coding, an object stripe is divided into K data shards and M parity shards.
 * Any K shards are sufficient to reconstruct the original payload, tolerating up to M concurrent node/drive failures.
 */
public record ShardTopology(int dataShards, int parityShards) {

    public ShardTopology {
        if (dataShards <= 0) {
            throw new IllegalArgumentException("dataShards must be > 0, got: " + dataShards);
        }
        if (parityShards < 0) {
            throw new IllegalArgumentException("parityShards must be >= 0, got: " + parityShards);
        }
    }

    /**
     * Total number of shards in this stripe (K + M).
     */
    public int totalShards() {
        return dataShards + parityShards;
    }

    /**
     * Read quorum: minimum number of shards required to reconstruct the object (K).
     */
    public int readQuorum() {
        return dataShards;
    }

    /**
     * Write quorum: minimum number of shard acks required for a successful put (K).
     */
    public int writeQuorum() {
        return dataShards;
    }

    /**
     * Maximum number of faulty or offline nodes tolerated without data loss (M).
     */
    public int maxFaultyNodes() {
        return parityShards;
    }

    /**
     * Resolves the effective topology for an erasure set.
     *
     * <p>If the set size matches this topology's total shards, this topology is used directly.
     * Otherwise, auto-scales dynamically (e.g. 2:1 data-to-parity ratio) across the available nodes.
     */
    public ShardTopology resolveFor(ErasureSet set) {
        Objects.requireNonNull(set, "set");
        return resolveFor(set.size());
    }

    /**
     * Resolves the effective topology for a given number of total shards / nodes.
     */
    public ShardTopology resolveFor(int totalShards) {
        if (totalShards == totalShards()) {
            return this;
        }
        int ds = Math.max(1, totalShards * 2 / 3);
        int ps = Math.max(0, totalShards - ds);
        return new ShardTopology(ds, ps);
    }
}
