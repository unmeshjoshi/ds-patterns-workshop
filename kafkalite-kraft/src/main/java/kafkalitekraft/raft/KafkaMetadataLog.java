package kafkalitekraft.raft;

import com.tickloom.ProcessId;
import com.tickloom.network.MessageCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Synchronous on-disk storage for {@link KafkaRaftClient}, mirroring Apache Kafka's
 * {@code QuorumStateStore} ({@code quorum-state}) and {@code KafkaMetadataLog} ({@code metadata.log}).
 *
 * <p>Matches {@code kafkalite.log.Log}'s synchronous {@link FileChannel} style so every append,
 * truncation, and quorum-state update is durable before the call returns.
 */
public class KafkaMetadataLog implements AutoCloseable {

    public record QuorumStateData(int epoch, ProcessId votedFor) {
        public static final QuorumStateData EMPTY = new QuorumStateData(0, null);
    }

    private static final String QUORUM_STATE_FILE = "quorum-state";
    private static final String METADATA_LOG_FILE = "metadata.log";

    private final Path dataDir;
    private final Path quorumStatePath;
    private final Path logPath;
    private final MessageCodec codec;
    private final FileChannel logChannel;

    public KafkaMetadataLog(Path dataDir, MessageCodec codec) throws IOException {
        this.dataDir = dataDir;
        this.codec = codec;
        Files.createDirectories(dataDir);
        this.quorumStatePath = dataDir.resolve(QUORUM_STATE_FILE);
        this.logPath = dataDir.resolve(METADATA_LOG_FILE);
        this.logChannel = FileChannel.open(
                logPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        this.logChannel.position(this.logChannel.size());
    }

    public QuorumStateData readQuorumState() throws IOException {
        if (!Files.exists(quorumStatePath)) {
            return QuorumStateData.EMPTY;
        }
        byte[] bytes = Files.readAllBytes(quorumStatePath);
        if (bytes.length == 0) {
            return QuorumStateData.EMPTY;
        }
        return codec.decode(bytes, QuorumStateData.class);
    }

    public void writeQuorumState(int epoch, ProcessId votedFor) throws IOException {
        byte[] bytes = codec.encode(new QuorumStateData(epoch, votedFor));
        Path tmp = dataDir.resolve(QUORUM_STATE_FILE + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFully(ch, ByteBuffer.wrap(bytes));
            ch.force(true);
        }
        Files.move(tmp, quorumStatePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    public List<LogEntry> readAllEntries() throws IOException {
        List<LogEntry> entries = new ArrayList<>();
        long size = logChannel.size();
        long pos = 0;
        ByteBuffer lenBuf = ByteBuffer.allocate(Integer.BYTES);

        while (pos + Integer.BYTES <= size) {
            lenBuf.clear();
            readFully(logChannel, lenBuf, pos);
            lenBuf.flip();
            int len = lenBuf.getInt();
            pos += Integer.BYTES;
            if (len < 0 || pos + len > size) {
                break;
            }
            ByteBuffer dataBuf = ByteBuffer.allocate(len);
            readFully(logChannel, dataBuf, pos);
            pos += len;
            entries.add(codec.decode(dataBuf.array(), LogEntry.class));
        }
        logChannel.position(pos);
        return entries;
    }

    public void append(LogEntry entry) throws IOException {
        byte[] bytes = codec.encode(entry);
        ByteBuffer buf = ByteBuffer.allocate(Integer.BYTES + bytes.length);
        buf.putInt(bytes.length);
        buf.put(bytes);
        buf.flip();
        logChannel.position(logChannel.size());
        writeFully(logChannel, buf);
        logChannel.force(true);
    }

    /** Rewrites the log file to retain only the given entries (used on follower conflict truncation). */
    public void rewrite(List<LogEntry> entries) throws IOException {
        logChannel.truncate(0);
        logChannel.position(0);
        for (LogEntry entry : entries) {
            byte[] bytes = codec.encode(entry);
            ByteBuffer buf = ByteBuffer.allocate(Integer.BYTES + bytes.length);
            buf.putInt(bytes.length);
            buf.put(bytes);
            buf.flip();
            writeFully(logChannel, buf);
        }
        logChannel.force(true);
    }

    private static void writeFully(FileChannel ch, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            ch.write(buf);
        }
    }

    private static void readFully(FileChannel ch, ByteBuffer buf, long pos) throws IOException {
        long offset = pos;
        while (buf.hasRemaining()) {
            int n = ch.read(buf, offset);
            if (n < 0) {
                break;
            }
            offset += n;
        }
    }

    @Override
    public void close() throws IOException {
        if (logChannel.isOpen()) {
            logChannel.close();
        }
    }
}
