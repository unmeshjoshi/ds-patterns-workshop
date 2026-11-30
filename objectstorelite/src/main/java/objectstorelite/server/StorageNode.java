package objectstorelite.server;

import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.Replica;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import objectstorelite.codec.ErasureCodec;
import objectstorelite.codec.ErasureSetMapper;
import objectstorelite.model.ErasureSet;
import objectstorelite.model.ObjectMeta;
import objectstorelite.model.ShardMetadata;
import objectstorelite.model.ShardTopology;
import objectstorelite.model.VersionEntry;
import objectstorelite.protocol.*;
import objectstorelite.storage.AtomicFiles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static objectstorelite.protocol.ObjectStoreProtocol.*;

/**
 * StorageNode represents a single storage server process owning an isolated disk directory.
 *
 * <p>Modeled after MinIO's symmetric architecture:
 * 1. <b>S3 Gateway / Coordinator</b>: Any node can receive client S3 requests (PUT, GET, GET_RANGE, DELETE).
 *    The coordinator maps the object key to an ErasureSet, encodes/decodes shards using Reed-Solomon,
 *    and coordinates with peer nodes over internal RPCs.
 * 2. <b>Storage Peer</b>: Stores local shard files and versioned metadata (xl.meta) on disk.
 *
 * <p>On disk, the directory structure mirrors MinIO's XL storage:
 * <pre>
 *   dataDir/
 *     buckets/
 *       photos/
 *         2025/vacation.jpg/
 *           xl.meta
 *           &lt;version-uuid&gt;/
 *             part.1
 *             shard.meta
 * </pre>
 */
public class StorageNode extends Replica {

    private static final Logger logger = LoggerFactory.getLogger(StorageNode.class);

    private final Path dataDir;
    private final ErasureSetMapper mapper;
    private final ShardTopology topology;

    public record LockInfo(String lockUid, long expiryTick) {
        public boolean isExpired(long tick) {
            return tick >= expiryTick;
        }
    }

    private final Map<String, LockInfo> grantedLocks = new HashMap<>();
    private long currentTick = 0;
    public static final long DEFAULT_LOCK_LEASE_TICKS = 20;
    private int writesHandled = 0;
    private int readsHandled = 0;

    public StorageNode(List<ProcessId> peerIds, ProcessParams processParams, Path dataDir) {
        this(peerIds, processParams, dataDir, null, new ShardTopology(4, 2));
    }

    public StorageNode(List<ProcessId> peerIds, ProcessParams processParams, Path dataDir,
                       ErasureSetMapper mapper, ShardTopology topology) {
        super(peerIds, processParams);
        this.dataDir = dataDir;
        this.topology = Objects.requireNonNull(topology, "topology");
        this.mapper = (mapper != null) ? mapper : createDefaultMapper();
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new RuntimeException("Failed to create storage directory: " + dataDir, e);
        }
    }

    private ErasureSetMapper createDefaultMapper() {
        return new ErasureSetMapper(
                ErasureSetMapper.Algorithm.CRCMOD,
                null,
                List.of(new ErasureSet(0, getAllNodes()))
        );
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        return Map.ofEntries(
                // Client-facing S3 Object Operations (Coordinator role)
                Map.entry(PUT_OBJECT, this::handlePutObject),
                Map.entry(GET_OBJECT, this::handleGetObject),
                Map.entry(GET_OBJECT_RANGE, this::handleGetObjectRange),
                Map.entry(GET_OBJECT_SIZE, this::handleGetObjectSize),
                Map.entry(LIST_OBJECTS, this::handleListObjects),
                Map.entry(DELETE_OBJECT, this::handleDeleteObject),

                // Internal Cluster Shard Operations (Peer role)
                Map.entry(PUT_SHARD, this::handlePutShard),
                Map.entry(PUT_SHARD_RESPONSE, this::handlePutShardResponse),
                Map.entry(GET_SHARD, this::handleGetShard),
                Map.entry(GET_SHARD_RESPONSE, this::handleGetShardResponse),
                Map.entry(DELETE_SHARD, this::handleDeleteShard),
                Map.entry(DELETE_SHARD_RESPONSE, this::handleDeleteShardResponse),
                Map.entry(LIST_KEYS, this::handleListKeys),
                Map.entry(LIST_KEYS_RESPONSE, this::handleListKeysResponse),
                Map.entry(GET_META, this::handleGetMeta),
                Map.entry(GET_META_RESPONSE, this::handleGetMetaResponse),

                // Internal Distributed Locking (dsync) Operations
                Map.entry(LOCK, this::handleLock),
                Map.entry(LOCK_RESPONSE, this::handleLockResponse),
                Map.entry(UNLOCK, this::handleUnlock),
                Map.entry(UNLOCK_RESPONSE, this::handleUnlockResponse)
        );
    }

    @Override
    protected TickCompletableFuture<?> onStart() {
        return TickCompletableFuture.completed(null);
    }

    @Override
    protected void onTick() {
        currentTick++;
        grantedLocks.entrySet().removeIf(entry -> entry.getValue().isExpired(currentTick));
    }

    public Path dataDir() {
        return dataDir;
    }

    public int writesHandled() {
        return writesHandled;
    }

    public int readsHandled() {
        return readsHandled;
    }

    public ErasureSetMapper mapper() {
        return mapper;
    }

    public ShardTopology topology() {
        return topology;
    }

    public boolean hasLock(String bucket, String key) {
        String resource = bucket + "/" + key;
        LockInfo info = grantedLocks.get(resource);
        return info != null && !info.isExpired(currentTick);
    }

    public LockInfo getLockInfo(String bucket, String key) {
        return grantedLocks.get(bucket + "/" + key);
    }

    public long currentTick() {
        return currentTick;
    }

    public int dataShards() {
        return topology.dataShards();
    }

    public int parityShards() {
        return topology.parityShards();
    }

    public Path resolveObjectDir(String bucket, String key) {
        return dataDir.resolve("buckets").resolve(bucket).resolve(key);
    }

    public Path resolveVersionDir(String bucket, String key, String versionId) {
        return resolveObjectDir(bucket, key).resolve(versionId);
    }

    public Path resolveShardFile(String bucket, String key, String versionId, int shardIndex) {
        return resolveVersionDir(bucket, key, versionId).resolve("part." + (shardIndex + 1));
    }

    public boolean hasShard(String bucket, String key, String versionId, int shardIndex) {
        return Files.exists(resolveShardFile(bucket, key, versionId, shardIndex));
    }

    // =========================================================================
    // Client-facing S3 API Handlers (Coordinator Role)
    // =========================================================================

    private void handlePutObject(Message msg) {
        PutObjectRequest request = deserializePayload(msg.payload(), PutObjectRequest.class);
        try {
            ErasureSet set = mapper.setFor(request.key());
            String lockUid = UUID.randomUUID().toString();

            TickCompletableFuture<String> putFuture;
            if (request.ifNoneMatch()) {
                // -------------------------------------------------------------------------
                // ARCHITECTURE NOTE: how put-if-absent is made atomic
                //
                // Delta Lake commits by creating _delta_log/<version>.json *only if absent*. That
                // one conditional write is what makes a multi-file table update atomic, so the
                // whole table format rests on whatever the store does here. Three real systems
                // answer it three different ways:
                //
                // 1. AWS S3 -- serialise per key in a dedicated metadata Keymap consensus tier.
                //    Details on S3's strong consistency architecture (in-memory witness fleet,
                //    cache coherence protocol, and metadata order of operations) are discussed
                //    by Werner Vogels in "Diving Deep on S3 Consistency":
                //    https://www.allthingsdistributed.com/2021/04/s3-strong-consistency.html
                //    What is public: strong read-after-write since Dec 2020, and If-None-Match
                //    on PutObject since Aug 2024.
                //
                // 2. Delta on S3 before Aug 2024 -- borrow an external CAS (DynamoDB).
                //    S3DynamoDBLogStore put a row in DynamoDB conditionally (attribute_not_exists)
                //    and whoever won wrote the bytes to S3.
                //
                // 3. MinIO -- a genuine distributed lock across the erasure set (dsync).
                //    xl-storage/cmd/dsync takes an exclusive lock on the key across the erasure
                //    set before checking existence and writing.
                //
                // WHAT objectstorelite DOES:
                //
                // Following MinIO's dsync pattern, the coordinator acquires an exclusive
                // distributed lock across a majority quorum of the erasure set nodes (acquireLock)
                // before evaluating existence and writing shards. Once the operation completes,
                // the lock is released across the set. This eliminates the distributed TOCTOU
                // (Time-Of-Check to Time-Of-Use) race for put-if-absent.
                // -------------------------------------------------------------------------
                putFuture = acquireLock(request.bucket(), request.key(), lockUid, set)
                        .thenCompose(v -> checkObjectExists(request.bucket(), request.key(), set))
                        .thenCompose(exists -> {
                            if (Boolean.TRUE.equals(exists)) {
                                TickCompletableFuture<String> failed = new TickCompletableFuture<>();
                                failed.fail(new IllegalStateException("PreconditionFailed: Object already exists"));
                                return failed;
                            }
                            return coordinatePutObject(request, set);
                        });

                putFuture.whenComplete((versionId, error) -> {
                    releaseLock(request.bucket(), request.key(), lockUid, set)
                            .whenComplete((ignored, releaseErr) -> {
                                if (error != null) {
                                    PutObjectResponse clientResp = PutObjectResponse.fail(request.bucket(), request.key(), error.getMessage());
                                    sendClientResponse(msg, clientResp, PUT_OBJECT_RESPONSE);
                                } else {
                                    PutObjectResponse clientResp = PutObjectResponse.ok(request.bucket(), request.key(), versionId);
                                    sendClientResponse(msg, clientResp, PUT_OBJECT_RESPONSE);
                                }
                            });
                });
            } else {
                putFuture = coordinatePutObject(request, set);
                putFuture.whenComplete((versionId, error) -> {
                    if (error != null) {
                        PutObjectResponse clientResp = PutObjectResponse.fail(request.bucket(), request.key(), error.getMessage());
                        sendClientResponse(msg, clientResp, PUT_OBJECT_RESPONSE);
                    } else {
                        PutObjectResponse clientResp = PutObjectResponse.ok(request.bucket(), request.key(), versionId);
                        sendClientResponse(msg, clientResp, PUT_OBJECT_RESPONSE);
                    }
                });
            }
        } catch (Exception e) {
            logger.warn("{}: Failed to coordinate PutObject: {}", id, e.getMessage());
            PutObjectResponse clientResp = PutObjectResponse.fail(request.bucket(), request.key(), e.getMessage());
            sendClientResponse(msg, clientResp, PUT_OBJECT_RESPONSE);
        }
    }

    private TickCompletableFuture<String> coordinatePutObject(PutObjectRequest request, ErasureSet set) {
        try {
            ShardTopology setTopology = topology.resolveFor(set);
            byte[][] shards = ErasureCodec.encode(request.data(), setTopology);
            long shardSize = shards[0].length;
            String versionId = UUID.randomUUID().toString();

            return this.<PutShardResponse>quorumRequest(PUT_SHARD)
                    .to(set.nodes())
                    .withPayloadPerNode((node, i) -> {
                        int shardIndex = i;
                        byte[] shardData = shards[shardIndex];
                        ShardMetadata meta = new ShardMetadata(shardIndex, shardSize, request.data().length, setTopology);
                        return new PutShardRequest(request.bucket(), request.key(), versionId, shardIndex, shardData, meta);
                    })
                    .withQuorumSize(setTopology.writeQuorum())
                    .countResponseIf(resp -> resp != null && resp.success())
                    .send()
                    .thenApply(responses -> versionId);
        } catch (Exception e) {
            logger.warn("{}: Failed to coordinate PutObject encoding: {}", id, e.getMessage());
            TickCompletableFuture<String> failed = new TickCompletableFuture<>();
            failed.fail(e);
            return failed;
        }
    }

    private TickCompletableFuture<Boolean> checkObjectExists(String bucket, String key, ErasureSet set) {
        TickCompletableFuture<Boolean> existsFuture = new TickCompletableFuture<>();
        this.<GetMetaResponse>quorumRequest(GET_META, new GetMetaRequest(bucket, key))
                .to(set.nodes())
                .withQuorumSize(1)
                .countResponseIf(resp -> resp != null && resp.exists() && resp.latestVersion() != null && !resp.latestVersion().deleted())
                .send()
                .whenComplete((responses, error) -> {
                    if (responses != null && !responses.isEmpty()) {
                        existsFuture.complete(true);
                    } else {
                        existsFuture.complete(false);
                    }
                });
        return existsFuture;
    }

    public TickCompletableFuture<Void> acquireLock(String bucket, String key, String lockUid, ErasureSet set) {
        return acquireLock(bucket, key, lockUid, LockRequest.DEFAULT_LEASE_TICKS, set);
    }

    public TickCompletableFuture<Void> acquireLock(String bucket, String key, String lockUid, long leaseTicks, ErasureSet set) {
        int lockQuorum = set.nodes().size() / 2 + 1;
        LockRequest req = new LockRequest(bucket, key, lockUid, leaseTicks);

        TickCompletableFuture<Void> lockFuture = new TickCompletableFuture<>();
        this.<LockResponse>quorumRequest(LOCK, req)
                .to(set.nodes())
                .withQuorumSize(lockQuorum)
                .countResponseIf(resp -> resp != null && resp.granted())
                .send()
                .whenComplete((responses, error) -> {
                    if (error != null) {
                        releaseLock(bucket, key, lockUid, set)
                                .whenComplete((v, err) -> lockFuture.fail(
                                        new IllegalStateException("Failed to acquire distributed lock for " + key + ": " + error.getMessage(), error)
                                ));
                    } else {
                        lockFuture.complete(null);
                    }
                });
        return lockFuture;
    }

    public TickCompletableFuture<Void> releaseLock(String bucket, String key, String lockUid, ErasureSet set) {
        int unlockQuorum = set.nodes().size() / 2 + 1;
        UnlockRequest req = new UnlockRequest(bucket, key, lockUid);
        return this.<UnlockResponse>quorumRequest(UNLOCK, req)
                .to(set.nodes())
                .withQuorumSize(unlockQuorum)
                .countResponseIf(resp -> resp != null && resp.success())
                .send()
                .thenApply(responses -> (Void) null);
    }

    private void handleGetObject(Message msg) {
        GetObjectRequest request = deserializePayload(msg.payload(), GetObjectRequest.class);
        coordinateGetObject(request.bucket(), request.key()).whenComplete((reconstructed, error) -> {
            if (error != null) {
                sendClientResponse(msg, GetObjectResponse.fail(request.bucket(), request.key(), error.getMessage()), GET_OBJECT_RESPONSE);
            } else {
                sendClientResponse(msg, GetObjectResponse.ok(request.bucket(), request.key(), reconstructed), GET_OBJECT_RESPONSE);
            }
        });
    }

    private void handleGetObjectRange(Message msg) {
        GetObjectRangeRequest request = deserializePayload(msg.payload(), GetObjectRangeRequest.class);
        coordinateGetObject(request.bucket(), request.key()).whenComplete((reconstructed, error) -> {
            if (error != null) {
                sendClientResponse(msg, GetObjectRangeResponse.fail(request.bucket(), request.key(), error.getMessage()), GET_OBJECT_RANGE_RESPONSE);
            } else {
                int start = (int) Math.max(0, request.offset());
                if (start >= reconstructed.length) {
                    sendClientResponse(msg, GetObjectRangeResponse.ok(request.bucket(), request.key(), new byte[0]), GET_OBJECT_RANGE_RESPONSE);
                    return;
                }
                int available = reconstructed.length - start;
                int len = (request.length() > 0) ? Math.min(request.length(), available) : available;
                byte[] slice = new byte[len];
                System.arraycopy(reconstructed, start, slice, 0, len);
                sendClientResponse(msg, GetObjectRangeResponse.ok(request.bucket(), request.key(), slice), GET_OBJECT_RANGE_RESPONSE);
            }
        });
    }

    private TickCompletableFuture<byte[]> coordinateGetObject(String bucket, String key) {
        try {
            ErasureSet set = mapper.setFor(key);
            ShardTopology setTopology = topology.resolveFor(set);
            int ds = setTopology.dataShards();

            return this.<GetShardResponse>quorumRequest(GET_SHARD)
                    .to(set.nodes())
                    .withPayloadPerNode((node, i) -> GetShardRequest.full(bucket, key, null, i))
                    .withQuorumSize(setTopology.readQuorum())
                    .countResponseIf(resp -> resp != null && resp.success())
                    .send()
                    .thenApply(responses -> {
                        try {
                            long objSize = -1;
                            byte[][] shards = new byte[set.size()][];
                            boolean[] shardPresent = new boolean[set.size()];
                            for (GetShardResponse resp : responses.values()) {
                                int shardIndex = resp.shardIndex();
                                shards[shardIndex] = resp.shardData();
                                shardPresent[shardIndex] = true;
                                if (resp.metadata() != null && objSize < 0) {
                                    objSize = resp.metadata().objectSize();
                                }
                            }
                            if (objSize < 0) {
                                for (byte[] s : shards) {
                                    if (s != null) {
                                        objSize = (long) s.length * ds;
                                        break;
                                    }
                                }
                            }
                            return ErasureCodec.decode(shards, shardPresent, objSize, setTopology);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
        } catch (Exception e) {
            TickCompletableFuture<byte[]> failed = new TickCompletableFuture<>();
            failed.fail(e);
            return failed;
        }
    }

    private void handleGetObjectSize(Message msg) {
        GetObjectSizeRequest request = deserializePayload(msg.payload(), GetObjectSizeRequest.class);
        try {
            ErasureSet set = mapper.setFor(request.key());
            this.<GetMetaResponse>quorumRequest(GET_META, new GetMetaRequest(request.bucket(), request.key()))
                    .to(set.nodes())
                    .withQuorumSize(1)
                    .countResponseIf(resp -> resp != null && resp.exists() && resp.latestVersion() != null && !resp.latestVersion().deleted())
                    .send()
                    .whenComplete((responses, err) -> {
                        if (responses != null && !responses.isEmpty()) {
                            GetMetaResponse resp = responses.values().iterator().next();
                            sendClientResponse(msg, GetObjectSizeResponse.ok(request.bucket(), request.key(), resp.latestVersion().objectSize()), GET_OBJECT_SIZE_RESPONSE);
                        } else {
                            sendClientResponse(msg, GetObjectSizeResponse.fail(request.bucket(), request.key(), "Object not found or deleted"), GET_OBJECT_SIZE_RESPONSE);
                        }
                    });
        } catch (Exception e) {
            sendClientResponse(msg, GetObjectSizeResponse.fail(request.bucket(), request.key(), e.getMessage()), GET_OBJECT_SIZE_RESPONSE);
        }
    }

    /**
     * Client-facing LIST. Mirrors S3 {@code ListObjectsV2} / MinIO's listing.
     *
     * <p>Unlike GET, there is no key to hash, so there is no single erasure set to ask.
     * Every node holds a slice of the keyspace, so the coordinator must ask all of them and
     * union the answers — which is why LIST is the expensive operation on an object store,
     * and why table formats work hard to avoid it.
     */
    private void handleListObjects(Message msg) {
        ListObjectsRequest request = deserializePayload(msg.payload(), ListObjectsRequest.class);
        try {
            // Storage nodes only — NOT getAllNodes(). On a shared bus that would send
            // ListKeys to brokers and Spark workers, which have no handler for it, and the
            // listing would silently miss whatever those ticks were waiting on.
            List<ProcessId> nodes = mapper.allNodes();
            this.<ListKeysResponse>quorumRequest(LIST_KEYS, new ListKeysRequest(request.bucket(), request.prefix()))
                    .to(nodes)
                    .waitForAll()
                    .send()
                    .whenComplete((responses, error) -> {
                        Set<String> union = new HashSet<>();
                        if (responses != null) {
                            for (ListKeysResponse resp : responses.values()) {
                                if (resp != null && resp.success()) {
                                    union.addAll(resp.keys());
                                }
                            }
                        }
                        List<String> keys = new ArrayList<>(union);
                        Collections.sort(keys);
                        sendClientResponse(msg, ListObjectsResponse.ok(request.bucket(), request.prefix(), keys), LIST_OBJECTS_RESPONSE);
                    });
        } catch (Exception e) {
            sendClientResponse(msg, ListObjectsResponse.fail(request.bucket(), request.prefix(), e.getMessage()),
                    LIST_OBJECTS_RESPONSE);
        }
    }

    /** Peer role: the keys this node holds locally, found by walking for xl.meta files. */
    private void handleListKeys(Message msg) {
        ListKeysRequest request = deserializePayload(msg.payload(), ListKeysRequest.class);
        try {
            Path bucketDir = dataDir.resolve("buckets").resolve(request.bucket());
            List<String> keys = new java.util.ArrayList<>();
            if (Files.exists(bucketDir)) {
                try (var walk = Files.walk(bucketDir)) {
                    walk.filter(pth -> pth.getFileName().toString().equals("xl.meta"))
                        .map(pth -> bucketDir.relativize(pth.getParent()).toString())
                        .filter(key -> key.startsWith(request.prefix()))
                        .forEach(keys::add);
                }
            }
            messageBus.sendMessage(createResponseMessage(msg, ListKeysResponse.ok(keys), LIST_KEYS_RESPONSE));
        } catch (Exception e) {
            try {
                messageBus.sendMessage(createResponseMessage(msg, ListKeysResponse.fail(e.getMessage()), LIST_KEYS_RESPONSE));
            } catch (IOException ignored) {}
        }
    }

    private void handleListKeysResponse(Message msg) {
        ListKeysResponse resp = deserializePayload(msg.payload(), ListKeysResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleDeleteObject(Message msg) {
        DeleteObjectRequest request = deserializePayload(msg.payload(), DeleteObjectRequest.class);
        try {
            ErasureSet set = mapper.setFor(request.key());
            String versionId = UUID.randomUUID().toString();
            ShardTopology setTopology = topology.resolveFor(set);

            this.<DeleteShardResponse>quorumRequest(DELETE_SHARD, new DeleteShardRequest(request.bucket(), request.key(), versionId))
                    .to(set.nodes())
                    .withQuorumSize(setTopology.writeQuorum())
                    .countResponseIf(resp -> resp != null && resp.success())
                    .send()
                    .whenComplete((responses, error) -> {
                        if (error != null) {
                            sendClientResponse(msg, DeleteObjectResponse.fail(request.bucket(), request.key(), error.getMessage()), DELETE_OBJECT_RESPONSE);
                        } else {
                            sendClientResponse(msg, DeleteObjectResponse.ok(request.bucket(), request.key(), versionId), DELETE_OBJECT_RESPONSE);
                        }
                    });
        } catch (Exception e) {
            sendClientResponse(msg, DeleteObjectResponse.fail(request.bucket(), request.key(), e.getMessage()), DELETE_OBJECT_RESPONSE);
        }
    }

    private void sendClientResponse(Message incomingMsg, Object responsePayload, MessageType type) {
        try {
            Message responseMsg = createResponseMessage(incomingMsg, responsePayload, type);
            messageBus.sendMessage(responseMsg);
        } catch (IOException e) {
            logger.warn("{}: Failed to send client response: {}", id, e.getMessage());
        }
    }

    private void handlePutShardResponse(Message msg) {
        PutShardResponse resp = deserializePayload(msg.payload(), PutShardResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleGetShardResponse(Message msg) {
        GetShardResponse resp = deserializePayload(msg.payload(), GetShardResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleDeleteShardResponse(Message msg) {
        DeleteShardResponse resp = deserializePayload(msg.payload(), DeleteShardResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleGetMetaResponse(Message msg) {
        GetMetaResponse resp = deserializePayload(msg.payload(), GetMetaResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleLock(Message msg) {
        LockRequest request = deserializePayload(msg.payload(), LockRequest.class);
        String resource = request.bucket() + "/" + request.key();
        LockInfo current = grantedLocks.get(resource);
        if (current == null || current.isExpired(currentTick) || current.lockUid().equals(request.lockUid())) {
            long lease = request.leaseTicks() > 0 ? request.leaseTicks() : DEFAULT_LOCK_LEASE_TICKS;
            grantedLocks.put(resource, new LockInfo(request.lockUid(), currentTick + lease));
            sendClientResponse(msg, LockResponse.ok(), LOCK_RESPONSE);
        } else {
            sendClientResponse(msg, LockResponse.denied("Already locked by " + current.lockUid() + " until tick " + current.expiryTick()), LOCK_RESPONSE);
        }
    }

    private void handleUnlock(Message msg) {
        UnlockRequest request = deserializePayload(msg.payload(), UnlockRequest.class);
        String resource = request.bucket() + "/" + request.key();
        LockInfo current = grantedLocks.get(resource);
        if (current != null && current.lockUid().equals(request.lockUid())) {
            grantedLocks.remove(resource);
        }
        sendClientResponse(msg, UnlockResponse.ok(), UNLOCK_RESPONSE);
    }

    private void handleLockResponse(Message msg) {
        LockResponse resp = deserializePayload(msg.payload(), LockResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    private void handleUnlockResponse(Message msg) {
        UnlockResponse resp = deserializePayload(msg.payload(), UnlockResponse.class);
        waitingList.handleResponse(msg.correlationId(), resp, msg.source());
    }

    // =========================================================================
    // Internal Disk / Shard Storage Handlers (Peer Role)
    // =========================================================================

    private void handlePutShard(Message msg) {
        PutShardRequest request = deserializePayload(msg.payload(), PutShardRequest.class);
        try {
            Path versionDir = resolveVersionDir(request.bucket(), request.key(), request.versionId());
            Files.createDirectories(versionDir);

            // 1. Write shard data atomically via temp file and atomic rename
            Path targetShardFile = resolveShardFile(request.bucket(), request.key(), request.versionId(), request.shardIndex());
            AtomicFiles.writeBytesAtomic(targetShardFile, request.shardData() != null ? request.shardData() : new byte[0]);

            // 2. Write shard metadata atomically if present
            if (request.metadata() != null) {
                Path metaFile = versionDir.resolve("shard.meta");
                AtomicFiles.writeStringAtomic(metaFile, request.metadata().serialize());
            }

            // 3. Update xl.meta on disk
            Path objectDir = resolveObjectDir(request.bucket(), request.key());
            Path xlMetaFile = objectDir.resolve("xl.meta");
            ObjectMeta objectMeta = ObjectMeta.read(xlMetaFile);

            long shardSize = request.shardData() != null ? request.shardData().length : 0;
            long objectSize = request.metadata() != null ? request.metadata().objectSize() : shardSize;
            int dataShards = request.metadata() != null ? request.metadata().dataShards() : 1;
            int parityShards = request.metadata() != null ? request.metadata().parityShards() : 0;

            VersionEntry entry = VersionEntry.createWithId(
                    request.versionId(),
                    objectSize,
                    dataShards,
                    parityShards,
                    shardSize,
                    List.of("part." + (request.shardIndex() + 1))
            );
            objectMeta.add(entry);
            objectMeta.write(xlMetaFile);

            writesHandled++;
            PutShardResponse response = PutShardResponse.ok(request.bucket(), request.key(), request.shardIndex());
            messageBus.sendMessage(createResponseMessage(msg, response, PUT_SHARD_RESPONSE));
        } catch (Exception e) {
            logger.warn("{}: Failed to store shard for {}/{}: {}", id, request.bucket(), request.key(), e.getMessage());
            PutShardResponse response = PutShardResponse.fail(request.bucket(), request.key(), request.shardIndex(), e.getMessage());
            try {
                messageBus.sendMessage(createResponseMessage(msg, response, PUT_SHARD_RESPONSE));
            } catch (IOException ignored) {}
        }
    }

    private void handleGetShard(Message msg) {
        GetShardRequest request = deserializePayload(msg.payload(), GetShardRequest.class);
        try {
            Path objectDir = resolveObjectDir(request.bucket(), request.key());
            Path xlMetaFile = objectDir.resolve("xl.meta");
            if (!Files.exists(xlMetaFile)) {
                sendGetShardFail(msg, request, "Object not found: " + request.key());
                return;
            }

            ObjectMeta meta = ObjectMeta.read(xlMetaFile);
            Optional<VersionEntry> versionOpt = (request.versionId() != null)
                    ? meta.findVersion(request.versionId())
                    : meta.latestVersion();

            if (versionOpt.isEmpty() || versionOpt.get().deleted()) {
                sendGetShardFail(msg, request, "Version not found or deleted");
                return;
            }

            VersionEntry version = versionOpt.get();
            Path shardFile = resolveShardFile(request.bucket(), request.key(), version.versionId(), request.shardIndex());
            if (!Files.exists(shardFile)) {
                sendGetShardFail(msg, request, "Shard part." + (request.shardIndex() + 1) + " not found on " + id);
                return;
            }

            byte[] data;
            long fileSize = Files.size(shardFile);
            if (request.length() <= 0 && request.offset() == 0) {
                data = Files.readAllBytes(shardFile);
            } else {
                long offset = Math.max(0, request.offset());
                long available = Math.max(0, fileSize - offset);
                int lengthToRead = (request.length() > 0)
                        ? (int) Math.min(request.length(), available)
                        : (int) available;

                data = new byte[lengthToRead];
                try (RandomAccessFile raf = new RandomAccessFile(shardFile.toFile(), "r")) {
                    raf.seek(offset);
                    raf.readFully(data);
                }
            }

            ShardMetadata shardMeta = new ShardMetadata(
                    request.shardIndex(),
                    version.shardSize(),
                    version.objectSize(),
                    version.dataShards(),
                    version.parityShards()
            );

            readsHandled++;
            GetShardResponse response = GetShardResponse.ok(request.bucket(), request.key(), request.shardIndex(), data, shardMeta);
            messageBus.sendMessage(createResponseMessage(msg, response, GET_SHARD_RESPONSE));
        } catch (Exception e) {
            logger.warn("{}: Failed to read shard for {}/{}: {}", id, request.bucket(), request.key(), e.getMessage());
            sendGetShardFail(msg, request, e.getMessage());
        }
    }

    private void handleDeleteShard(Message msg) {
        DeleteShardRequest request = deserializePayload(msg.payload(), DeleteShardRequest.class);
        try {
            Path objectDir = resolveObjectDir(request.bucket(), request.key());
            Path xlMetaFile = objectDir.resolve("xl.meta");
            ObjectMeta objectMeta = ObjectMeta.read(xlMetaFile);

            String versionId = request.versionId() != null ? request.versionId() : UUID.randomUUID().toString();
            VersionEntry deleteMarker = VersionEntry.createDeleteMarker(versionId);
            objectMeta.add(deleteMarker);
            objectMeta.write(xlMetaFile);

            messageBus.sendMessage(createResponseMessage(msg, DeleteShardResponse.ok(request.bucket(), request.key()), DELETE_SHARD_RESPONSE));
        } catch (Exception e) {
            try {
                messageBus.sendMessage(createResponseMessage(msg, DeleteShardResponse.fail(request.bucket(), request.key(), e.getMessage()), DELETE_SHARD_RESPONSE));
            } catch (IOException ignored) {}
        }
    }

    private void handleGetMeta(Message msg) {
        GetMetaRequest request = deserializePayload(msg.payload(), GetMetaRequest.class);
        try {
            Path objectDir = resolveObjectDir(request.bucket(), request.key());
            Path xlMetaFile = objectDir.resolve("xl.meta");
            if (!Files.exists(xlMetaFile)) {
                messageBus.sendMessage(createResponseMessage(msg, GetMetaResponse.notFound(request.bucket(), request.key()), GET_META_RESPONSE));
                return;
            }
            ObjectMeta meta = ObjectMeta.read(xlMetaFile);
            Optional<VersionEntry> latest = meta.latestVersion();
            if (latest.isEmpty()) {
                messageBus.sendMessage(createResponseMessage(msg, GetMetaResponse.notFound(request.bucket(), request.key()), GET_META_RESPONSE));
            } else {
                messageBus.sendMessage(createResponseMessage(msg, GetMetaResponse.ok(request.bucket(), request.key(), latest.get()), GET_META_RESPONSE));
            }
        } catch (Exception e) {
            try {
                messageBus.sendMessage(createResponseMessage(msg, GetMetaResponse.fail(request.bucket(), request.key(), e.getMessage()), GET_META_RESPONSE));
            } catch (IOException ignored) {}
        }
    }

    private void sendGetShardFail(Message msg, GetShardRequest request, String error) {
        GetShardResponse response = GetShardResponse.fail(request.bucket(), request.key(), request.shardIndex(), error);
        try {
            messageBus.sendMessage(createResponseMessage(msg, response, GET_SHARD_RESPONSE));
        } catch (IOException ignored) {}
    }

    /**
     * Publishes a file by renaming it into place, so a reader never sees a partial write.
     *
     * <p>Note what this does <b>not</b> give: POSIX {@code rename()} overwrites the target
     * unconditionally, so this is atomic publish only — never put-if-absent. Code that needs
     * to claim a name exclusively must use {@code Files.createLink}, as deltalite's commit log
     * does. See WORKSHOP-PLAN.md D13.
     *
     * <p>The fallback is a deliberate portability hedge on filesystems without atomic rename
     * (some network mounts). It silently reopens the torn-read window, which is acceptable for
     * a workshop and would not be in production.
     */
    private void moveAtomic(Path source, Path target) throws IOException {
        AtomicFiles.moveAtomic(source, target);
    }
}
