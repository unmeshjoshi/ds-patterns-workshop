package objectstorelite.codec;

import com.backblaze.erasure.ReedSolomon;
import objectstorelite.model.ShardFile;
import objectstorelite.model.ShardTopology;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Reed-Solomon erasure coding wrapper powered by Backblaze Galois field tables.
 * Supports both in-memory byte arrays and streamed multi-megabyte files (e.g. video files).
 */
public final class ErasureCodec {

    public static final int DEFAULT_BLOCK_SIZE = 1024 * 1024; // 1 MB blocks

    private ErasureCodec() {}

    /**
     * Computes the shard size in bytes for a block of data across N data shards,
     * padding to ensure all shards are equally sized.
     */
    public static int getBytesInShard(int noOfShards, int bytesInBlock) {
        int bytesWithPadding = bytesInBlock + paddingBytes(bytesInBlock, noOfShards);
        return bytesWithPadding / noOfShards;
    }

    public static int paddingBytes(int bytesInBlock, int noOfShards) {
        int remainder = bytesInBlock % noOfShards;
        return remainder == 0 ? 0 : noOfShards - remainder;
    }

    /**
     * Encodes in-memory byte array into (dataShards + parityShards) shards.
     */
    public static byte[][] encode(byte[] data, int dataShards, int parityShards) {
        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        return encodeBlock(data, data.length, dataShards, parityShards, reedSolomon);
    }

    /**
     * Encodes in-memory byte array using the specified shard topology.
     */
    public static byte[][] encode(byte[] data, ShardTopology topology) {
        return encode(data, topology.dataShards(), topology.parityShards());
    }

    /**
     * Decodes in-memory shards into the original byte array using the specified shard topology.
     */
    public static byte[] decode(byte[][] shards, boolean[] shardPresent, long objectSize,
                                ShardTopology topology) throws IOException {
        return decode(shards, shardPresent, objectSize, topology.dataShards(), topology.parityShards());
    }

    /**
     * Decodes in-memory shards into the original byte array.
     * Reconstructs missing data shards if needed using Reed-Solomon decoding.
     */
    public static byte[] decode(byte[][] shards, boolean[] shardPresent, long objectSize,
                                int dataShards, int parityShards) throws IOException {
        int totalShards = dataShards + parityShards;
        int availableCount = countAvailableShards(shards, shardPresent, totalShards);
        if (availableCount < dataShards) {
            throw new IOException("Quorum not met. Available shards: " + availableCount
                    + ", required: " + dataShards);
        }

        int shardSize = findShardSize(shards, totalShards);
        if (!allDataShardsPresent(shards, shardPresent, dataShards)) {
            allocateMissingShardBuffers(shards, totalShards, shardSize);
            ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
            reedSolomon.decodeMissing(shards, shardPresent, 0, shardSize);
        }

        return reassembleDataShards(shards, dataShards, shardSize, (int) objectSize);
    }

    /**
     * Encodes an input stream (e.g. 62MB video) into shard files on disk across dataShards + parityShards.
     */
    public static List<ShardFile> encodeStreamToFiles(InputStream input, Path outputDir,
                                                      int dataShards, int parityShards,
                                                      int blockSize) throws IOException {
        Files.createDirectories(outputDir);
        int totalShards = dataShards + parityShards;
        List<ShardFile> shardFiles = createShardFileDescriptors(outputDir, totalShards);
        OutputStream[] shardOutputs = openShardOutputs(shardFiles);

        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        byte[] blockBuffer = new byte[blockSize];

        try {
            int bytesRead;
            while ((bytesRead = readFullBlock(input, blockBuffer)) > 0) {
                byte[][] encodedShards = encodeBlock(blockBuffer, bytesRead, dataShards, parityShards, reedSolomon);
                writeShards(shardOutputs, encodedShards);
            }
        } finally {
            closeQuietly(shardOutputs);
        }

        return shardFiles;
    }

    /**
     * Decodes shard files on disk back into the target stream, reconstructing any missing shards on the fly.
     */
    public static void decodeFilesToStream(List<Path> shardPaths, OutputStream output, long objectSize,
                                           int dataShards, int parityShards, int blockSize) throws IOException {
        int totalShards = dataShards + parityShards;
        InputStream[] shardInputs = new InputStream[totalShards];
        boolean[] shardPresent = new boolean[totalShards];

        try {
            int availableCount = openAvailableShardInputs(shardPaths, shardInputs, shardPresent);
            if (availableCount < dataShards) {
                throw new IOException("Quorum not met to decode: " + availableCount
                        + " available < " + dataShards + " required");
            }

            ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
            long bytesRemaining = objectSize;
            while (bytesRemaining > 0) {
                int currentBlockBytes = (int) Math.min(blockSize, bytesRemaining);
                byte[][] shards = readAndDecodeBlock(shardInputs, shardPresent, currentBlockBytes, dataShards, reedSolomon);
                writeDataShards(output, shards, dataShards, currentBlockBytes);
                bytesRemaining -= currentBlockBytes;
            }
        } finally {
            closeQuietly(shardInputs);
        }
    }

    // ===============================================================================
    // Block encoding & decoding helpers
    // ===============================================================================

    private static byte[][] encodeBlock(byte[] block, int length, int dataShards, int parityShards,
                                        ReedSolomon reedSolomon) {
        int totalShards = dataShards + parityShards;
        int shardSize = getBytesInShard(dataShards, length);
        byte[][] shards = splitIntoDataShards(block, length, dataShards, totalShards, shardSize);
        reedSolomon.encodeParity(shards, 0, shardSize);
        return shards;
    }

    private static byte[][] splitIntoDataShards(byte[] block, int length,
                                                int dataShards, int totalShards, int shardSize) {
        byte[][] shards = new byte[totalShards][shardSize];
        for (int i = 0; i < dataShards; i++) {
            int offset = i * shardSize;
            if (offset < length) {
                int bytesToCopy = Math.min(shardSize, length - offset);
                System.arraycopy(block, offset, shards[i], 0, bytesToCopy);
            }
        }
        return shards;
    }

    private static byte[][] readAndDecodeBlock(InputStream[] shardInputs, boolean[] shardPresent,
                                               int blockBytes, int dataShards,
                                               ReedSolomon reedSolomon) throws IOException {
        int shardSize = getBytesInShard(dataShards, blockBytes);
        byte[][] shards = new byte[shardInputs.length][shardSize];
        for (int i = 0; i < shardInputs.length; i++) {
            if (shardPresent[i]) {
                readExact(shardInputs[i], shards[i], shardSize);
            }
        }
        reedSolomon.decodeMissing(shards, shardPresent, 0, shardSize);
        return shards;
    }

    private static void writeDataShards(OutputStream output, byte[][] shards,
                                        int dataShards, int blockBytes) throws IOException {
        int written = 0;
        for (int i = 0; i < dataShards; i++) {
            int bytesToWrite = Math.min(shards[i].length, blockBytes - written);
            if (bytesToWrite <= 0) {
                break;
            }
            output.write(shards[i], 0, bytesToWrite);
            written += bytesToWrite;
        }
    }

    private static byte[] reassembleDataShards(byte[][] shards, int dataShards, int shardSize, int objectSize) {
        byte[] reconstructed = new byte[objectSize];
        int bytesWritten = 0;
        for (int i = 0; i < dataShards; i++) {
            int bytesToCopy = Math.min(shardSize, objectSize - bytesWritten);
            if (bytesToCopy <= 0) {
                break;
            }
            System.arraycopy(shards[i], 0, reconstructed, bytesWritten, bytesToCopy);
            bytesWritten += bytesToCopy;
        }
        return reconstructed;
    }

    private static int countAvailableShards(byte[][] shards, boolean[] shardPresent, int totalShards) {
        int count = 0;
        for (int i = 0; i < totalShards; i++) {
            if (shardPresent[i] && shards[i] != null) {
                count++;
            }
        }
        return count;
    }

    private static int findShardSize(byte[][] shards, int totalShards) {
        for (int i = 0; i < totalShards; i++) {
            if (shards[i] != null) {
                return shards[i].length;
            }
        }
        return 0;
    }

    private static boolean allDataShardsPresent(byte[][] shards, boolean[] shardPresent, int dataShards) {
        for (int i = 0; i < dataShards; i++) {
            if (!shardPresent[i] || shards[i] == null) {
                return false;
            }
        }
        return true;
    }

    private static void allocateMissingShardBuffers(byte[][] shards, int totalShards, int shardSize) {
        for (int i = 0; i < totalShards; i++) {
            if (shards[i] == null) {
                shards[i] = new byte[shardSize];
            }
        }
    }

    // ===============================================================================
    // Stream I/O helpers
    // ===============================================================================

    private static List<ShardFile> createShardFileDescriptors(Path outputDir, int totalShards) {
        List<ShardFile> shardFiles = new ArrayList<>(totalShards);
        for (int i = 0; i < totalShards; i++) {
            shardFiles.add(new ShardFile(i, outputDir.resolve("part." + (i + 1))));
        }
        return shardFiles;
    }

    private static OutputStream[] openShardOutputs(List<ShardFile> shardFiles) throws IOException {
        OutputStream[] streams = new OutputStream[shardFiles.size()];
        try {
            for (int i = 0; i < shardFiles.size(); i++) {
                streams[i] = new BufferedOutputStream(Files.newOutputStream(shardFiles.get(i).path()));
            }
            return streams;
        } catch (IOException e) {
            closeQuietly(streams);
            throw e;
        }
    }

    private static int openAvailableShardInputs(List<Path> shardPaths, InputStream[] streams,
                                                boolean[] shardPresent) throws IOException {
        int availableCount = 0;
        for (int i = 0; i < streams.length; i++) {
            Path path = (i < shardPaths.size()) ? shardPaths.get(i) : null;
            if (path != null && Files.exists(path)) {
                streams[i] = new BufferedInputStream(Files.newInputStream(path));
                shardPresent[i] = true;
                availableCount++;
            }
        }
        return availableCount;
    }

    private static void writeShards(OutputStream[] shardOutputs, byte[][] shards) throws IOException {
        for (int i = 0; i < shardOutputs.length; i++) {
            shardOutputs[i].write(shards[i], 0, shards[i].length);
        }
    }

    private static int readFullBlock(InputStream input, byte[] buffer) throws IOException {
        int total = 0;
        while (total < buffer.length) {
            int read = input.read(buffer, total, buffer.length - total);
            if (read == -1) break;
            total += read;
        }
        return total;
    }

    private static void readExact(InputStream stream, byte[] buffer, int length) throws IOException {
        int total = 0;
        while (total < length) {
            int read = stream.read(buffer, total, length - total);
            if (read == -1) {
                Arrays.fill(buffer, total, length, (byte) 0);
                break;
            }
            total += read;
        }
    }

    private static void closeQuietly(Closeable... resources) {
        for (Closeable resource : resources) {
            if (resource != null) {
                try {
                    resource.close();
                } catch (IOException ignored) {}
            }
        }
    }
}
