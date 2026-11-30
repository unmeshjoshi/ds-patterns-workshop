package objectstorelite.model;

import com.tickloom.ProcessId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("ShardTopology tests")
class ShardTopologyTest {

    @Test
    @DisplayName("Should initialize and return correct topology attributes")
    void shouldInitializeAttributes() {
        ShardTopology topology = new ShardTopology(4, 2);

        assertEquals(4, topology.dataShards());
        assertEquals(2, topology.parityShards());
        assertEquals(6, topology.totalShards());
        assertEquals(4, topology.readQuorum());
        assertEquals(4, topology.writeQuorum());
        assertEquals(2, topology.maxFaultyNodes());
    }

    @Test
    @DisplayName("Should reject invalid dataShards or parityShards")
    void shouldRejectInvalidValues() {
        assertThrows(IllegalArgumentException.class, () -> new ShardTopology(0, 2));
        assertThrows(IllegalArgumentException.class, () -> new ShardTopology(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> new ShardTopology(4, -1));
    }

    @Test
    @DisplayName("Should allow zero parity shards (pure partitioning)")
    void shouldAllowZeroParity() {
        ShardTopology topology = new ShardTopology(4, 0);
        assertEquals(4, topology.totalShards());
        assertEquals(0, topology.parityShards());
        assertEquals(0, topology.maxFaultyNodes());
    }

    @Test
    @DisplayName("resolveFor with matching total shards should return the exact same instance")
    void shouldReturnSameInstanceWhenMatching() {
        ShardTopology topology = new ShardTopology(4, 2);
        ErasureSet matchingSet = new ErasureSet(0, List.of(
                new ProcessId("node-0"), new ProcessId("node-1"), new ProcessId("node-2"),
                new ProcessId("node-3"), new ProcessId("node-4"), new ProcessId("node-5")
        ));

        assertSame(topology, topology.resolveFor(matchingSet));
        assertSame(topology, topology.resolveFor(6));
    }

    @Test
    @DisplayName("resolveFor should dynamically scale 2:1 when set size differs")
    void shouldScaleDynamicallyWhenSetSizeDiffers() {
        ShardTopology topology = new ShardTopology(4, 2);

        // 3-node set (e.g. ad-hoc test cluster): 3 * 2 / 3 = 2 data, 1 parity
        ErasureSet set3 = new ErasureSet(0, List.of(
                new ProcessId("node-0"), new ProcessId("node-1"), new ProcessId("node-2")
        ));
        ShardTopology resolved3 = topology.resolveFor(set3);
        assertEquals(2, resolved3.dataShards());
        assertEquals(1, resolved3.parityShards());
        assertEquals(3, resolved3.totalShards());

        // 9-node set: 9 * 2 / 3 = 6 data, 3 parity
        ShardTopology resolved9 = topology.resolveFor(9);
        assertEquals(6, resolved9.dataShards());
        assertEquals(3, resolved9.parityShards());
        assertEquals(9, resolved9.totalShards());
    }

    @Test
    @DisplayName("resolveFor should handle small edge cases without zero data shards")
    void shouldHandleSmallEdgeCases() {
        ShardTopology topology = new ShardTopology(4, 2);

        // 1-node edge case
        ShardTopology resolved1 = topology.resolveFor(1);
        assertEquals(1, resolved1.dataShards());
        assertEquals(0, resolved1.parityShards());

        // 2-node edge case: 2 * 2 / 3 = 1 data, 1 parity
        ShardTopology resolved2 = topology.resolveFor(2);
        assertEquals(1, resolved2.dataShards());
        assertEquals(1, resolved2.parityShards());
    }
}
