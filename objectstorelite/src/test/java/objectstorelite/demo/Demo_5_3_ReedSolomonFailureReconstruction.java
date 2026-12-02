package objectstorelite.demo;

import objectstorelite.codec.ErasureCodec;
import objectstorelite.model.ShardFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SLIDE: Reed-Solomon Encode and Reconstruct   (demo 5.3)
 *
 * <p>Demonstrates full-scale Reed-Solomon failure reconstruction on real multimedia data:
 * the 62 MB video file {@code BigBuckBunny_320x180.mp4}.
 *
 * <p>Cluster topology:
 * <ul>
 *     <li>6 storage nodes in an Erasure Set with RS(4,2) configuration: 4 data + 2 parity shards.</li>
 *     <li>Each node stores its shard independently on its local storage partition.</li>
 * </ul>
 *
 * <p>Failure scenarios tested:
 * <ol>
 *     <li><b>Tolerated failure (≤ M=2 nodes dead)</b>: 2 drives (e.g. node-1 and node-4) are destroyed.
 *         Reed-Solomon uses the remaining 4 nodes (exact K quorum) to reconstruct the entire 62 MB video.
 *         SHA-256 hash matches the original bit-for-bit in ~1 second!</li>
 *     <li><b>Fatal failure (> M=2 nodes dead)</b>: 3 drives (e.g. node-0, node-1, node-2) are destroyed.
 *         Available nodes = 3 &lt; K=4 quorum. Read fails immediately with quorum exception.</li>
 * </ol>
 */
public class Demo_5_3_ReedSolomonFailureReconstruction {

    // TRY IT: change DATA_SHARDS to 8 and PARITY_SHARDS to 4 for RS(8,4) across 12 drives.
    //         The node count, failure scenarios, and storage overhead all derive from these two
    //         numbers, and the cluster then tolerates up to 4 simultaneous drive failures.
    public static final int DATA_SHARDS = 4;
    public static final int PARITY_SHARDS = 2;
    public static final int TOTAL_SHARDS = DATA_SHARDS + PARITY_SHARDS;

    public static final String VIDEO_RESOURCE = "BigBuckBunny_320x180.mp4";

    @TempDir
    Path tempClusterDir;

    @Test
    @DisplayName("5.3 · RS(K,M) reconstructs the video bit-for-bit when M nodes fail, and fails at M+1")
    void demonstrateVideoReconstructionUnderNodeFailures() throws Exception {
        printBanner();

        SourceVideo video = ingestSourceVideo(VIDEO_RESOURCE);
        List<Path> shardPaths = encodeAndDistributeShards(video);

        verifyToleratedFailureReconstructsBitForBit(video, shardPaths);
        verifyExceedingParityLimitFailsQuorum(video, shardPaths);

        printKeyTakeaway();
    }

    // ===============================================================================
    // Step 1: Ingest source video
    // ===============================================================================

    private record SourceVideo(Path path, long sizeBytes, String sha256) {}

    private SourceVideo ingestSourceVideo(String resourceName) throws Exception {
        InputStream resourceStream = getClass().getClassLoader().getResourceAsStream(resourceName);
        assertNotNull(resourceStream, "Test video file " + resourceName + " must be present");

        Path sourceVideo = tempClusterDir.resolve("original_" + resourceName);
        try (resourceStream; OutputStream os = new BufferedOutputStream(Files.newOutputStream(sourceVideo))) {
            resourceStream.transferTo(os);
        }

        SourceVideo video = new SourceVideo(sourceVideo, Files.size(sourceVideo), computeSha256(sourceVideo));
        System.out.printf("\n--- 1. Source Video Ingestion ---\n");
        System.out.printf("  Filename:    %s\n", resourceName);
        System.out.printf("  File size:   %,d bytes (%.2f MB)\n", video.sizeBytes(), toMegabytes(video.sizeBytes()));
        System.out.printf("  SHA-256:     %s\n", video.sha256());
        return video;
    }

    // ===============================================================================
    // Step 2: Encode and distribute shards across storage nodes
    // ===============================================================================

    private List<Path> encodeAndDistributeShards(SourceVideo video) throws IOException {
        System.out.printf("\n--- 2. RS(%d,%d) Sharding across %d Storage Nodes ---\n",
                DATA_SHARDS, PARITY_SHARDS, TOTAL_SHARDS);

        long encodeStart = System.currentTimeMillis();
        List<ShardFile> shardFiles;
        try (InputStream in = new BufferedInputStream(Files.newInputStream(video.path()))) {
            shardFiles = ErasureCodec.encodeStreamToFiles(
                    in,
                    tempClusterDir.resolve("staging"),
                    DATA_SHARDS,
                    PARITY_SHARDS,
                    ErasureCodec.DEFAULT_BLOCK_SIZE
            );
        }
        long encodeMs = System.currentTimeMillis() - encodeStart;

        List<Path> storedShardPaths = distributeToStorageNodes(shardFiles);
        System.out.printf("  Encoding completed in %d ms (%,.1f MB/s)\n",
                encodeMs, throughputMbPerSec(video.sizeBytes(), encodeMs));
        return storedShardPaths;
    }

    private List<Path> distributeToStorageNodes(List<ShardFile> shardFiles) throws IOException {
        List<Path> storedShardPaths = new ArrayList<>(TOTAL_SHARDS);
        for (int i = 0; i < TOTAL_SHARDS; i++) {
            Path nodeDir = tempClusterDir.resolve("storage-node-" + i);
            Files.createDirectories(nodeDir);

            Path targetShard = nodeDir.resolve("part." + (i + 1));
            Files.move(shardFiles.get(i).path(), targetShard);
            storedShardPaths.add(targetShard);

            String role = (i < DATA_SHARDS) ? "DATA  " : "PARITY";
            int roleIndex = (i < DATA_SHARDS) ? i : i - DATA_SHARDS;
            System.out.printf("  Node %d [%s shard %d]: %,10d bytes  -> %s\n",
                    i, role, roleIndex, Files.size(targetShard), targetShard.getFileName());
        }
        return storedShardPaths;
    }

    // ===============================================================================
    // Step 3: Scenario A — M node failures (tolerated)
    // ===============================================================================

    private void verifyToleratedFailureReconstructsBitForBit(SourceVideo video, List<Path> shardPaths)
            throws Exception {
        System.out.printf("%n--- 3. Scenario A: Failure of %d Nodes (the limit RS(%d,%d) tolerates) ---%n",
                PARITY_SHARDS, DATA_SHARDS, PARITY_SHARDS);

        List<Path> availableShards = simulateNodeFailures(shardPaths, spreadKills(PARITY_SHARDS));
        System.out.printf("  Surviving healthy nodes:     %d of %d (exact K=%d quorum met)%n",
                TOTAL_SHARDS - PARITY_SHARDS, TOTAL_SHARDS, DATA_SHARDS);

        Path reconstructed = tempClusterDir.resolve("reconstructed_scenario_a.mp4");
        long decodeStart = System.currentTimeMillis();
        reconstructVideo(availableShards, video.sizeBytes(), reconstructed);
        long decodeMs = System.currentTimeMillis() - decodeStart;

        String reconstructedSha256 = computeSha256(reconstructed);
        System.out.printf("  Reconstruction time: %d ms (%,.1f MB/s)\n",
                decodeMs, throughputMbPerSec(video.sizeBytes(), decodeMs));
        System.out.printf("  Reconstructed SHA:   %s\n", reconstructedSha256);
        System.out.printf("  Original SHA:        %s\n", video.sha256());

        assertEquals(video.sha256(), reconstructedSha256,
                "Reconstructed 62MB video must be 100% bit-exact with original!");
        System.out.println("  ✅ Bit-for-bit identical verification succeeded!");
    }

    // ===============================================================================
    // Step 4: Scenario B — M + 1 node failures (quorum lost)
    // ===============================================================================

    private void verifyExceedingParityLimitFailsQuorum(SourceVideo video, List<Path> shardPaths) {
        int failedCount = PARITY_SHARDS + 1;
        System.out.printf("%n--- 4. Scenario B: Failure of %d Nodes (one past the M=%d parity limit) ---%n",
                failedCount, PARITY_SHARDS);

        List<Path> availableShards = simulateNodeFailures(shardPaths, firstNodes(failedCount));
        System.out.printf("  Surviving healthy nodes:   %d of %d (BELOW K=%d quorum!)%n",
                TOTAL_SHARDS - failedCount, TOTAL_SHARDS, DATA_SHARDS);

        Path failedOutput = tempClusterDir.resolve("failed.mp4");
        IOException thrown = assertThrows(IOException.class,
                () -> reconstructVideo(availableShards, video.sizeBytes(), failedOutput));

        System.out.printf("  🛑 Read Quorum Rejected: \"%s\"\n", thrown.getMessage());
        assertTrue(thrown.getMessage().contains("Quorum not met"), "Must fail with quorum error");
    }

    // ===============================================================================
    // Helpers: failure simulation, decoding, hashing, and reporting
    // ===============================================================================

    private static List<Path> simulateNodeFailures(List<Path> shardPaths, List<Integer> deadNodes) {
        List<Path> availableShards = new ArrayList<>(shardPaths);
        for (int dead : deadNodes) {
            availableShards.set(dead, null);
            System.out.printf("  💥 Node %d (%s shard): KILLED (drive unreadable)%n", dead, shardRole(dead));
        }
        return availableShards;
    }

    private static void reconstructVideo(List<Path> availableShards, long originalSize, Path outputFile)
            throws IOException {
        try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(outputFile))) {
            ErasureCodec.decodeFilesToStream(
                    availableShards,
                    out,
                    originalSize,
                    DATA_SHARDS,
                    PARITY_SHARDS,
                    ErasureCodec.DEFAULT_BLOCK_SIZE
            );
        }
    }

    /**
     * Picks {@code count} shard indices to destroy, alternating between the data shards and the
     * parity shards. Killing only parity would be the easy case — RS has to rebuild real data.
     */
    private static List<Integer> spreadKills(int count) {
        List<Integer> kills = new ArrayList<>();
        int fromData = 0, fromParity = 0;
        for (int i = 0; i < count; i++) {
            if (i % 2 == 0 && fromData < DATA_SHARDS) {
                kills.add(fromData++);
            } else if (fromParity < PARITY_SHARDS) {
                kills.add(DATA_SHARDS + fromParity++);
            } else {
                kills.add(fromData++);
            }
        }
        return kills;
    }

    private static List<Integer> firstNodes(int count) {
        return IntStream.range(0, count).boxed().toList();
    }

    private static String shardRole(int index) {
        return index < DATA_SHARDS ? "Data" : "Parity";
    }

    private static double toMegabytes(long bytes) {
        return bytes / (1024.0 * 1024.0);
    }

    private static double throughputMbPerSec(long bytes, long elapsedMs) {
        return toMegabytes(bytes) / (Math.max(1, elapsedMs) / 1000.0);
    }

    private static void printBanner() {
        System.out.println("\n" + "=".repeat(72));
        System.out.println(" DEMO 5.3: REED-SOLOMON RECONSTRUCTION WITH 62MB VIDEO UNDER NODE FAILURES");
        System.out.println("=".repeat(72));
    }

    private static void printKeyTakeaway() {
        System.out.println("\n── key takeaway ──");
        System.out.printf("  Reed-Solomon RS(K,M) provides absolute mathematical durability:\n");
        System.out.printf("  - Any ≤ %d drive failures: 100%% byte-for-byte instant reconstruction.\n", PARITY_SHARDS);
        System.out.printf("  - > %d drive failures: Quorum fails safely, preventing silent corruption.\n", PARITY_SHARDS);
    }

    private static String computeSha256(Path file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream is = new BufferedInputStream(Files.newInputStream(file))) {
            byte[] buf = new byte[64 * 1024];
            int read;
            while ((read = is.read(buf)) != -1) {
                digest.update(buf, 0, read);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
