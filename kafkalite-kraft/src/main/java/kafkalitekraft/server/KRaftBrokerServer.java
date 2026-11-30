package kafkalitekraft.server;

import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.Replica;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import kafkalite.api.FetchIsolation;
import kafkalite.api.FetchRequest;
import kafkalite.api.FetchResponse;
import kafkalite.api.ProduceRequest;
import kafkalite.api.ProduceResponse;
import kafkalite.cluster.Broker;
import kafkalite.cluster.ReplicaManager;
import kafkalite.common.Config;
import kafkalite.common.TopicAndPartition;
import kafkalite.partition.Partition;
import kafkalite.server.BrokerServer;
import kafkalitekraft.controller.messages.BrokerHeartbeatRequest;
import kafkalitekraft.controller.messages.BrokerHeartbeatResponse;
import kafkalitekraft.controller.messages.RegisterBrokerRequest;
import kafkalitekraft.controller.messages.RegisterBrokerResponse;
import kafkalitekraft.metadata.MetadataImage;
import kafkalitekraft.metadata.MetadataRecord;
import kafkalitekraft.raft.KafkaRaftClient;
import kafkalitekraft.raft.LeaderAndEpoch;
import kafkalitekraft.raft.RaftClientListener;
import kafkalitekraft.raft.messages.KRaftMessageTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * KRaft-mode Kafka broker (KIP-500), side by side with ZooKeeper-based {@link BrokerServer}.
 *
 * <p>Uses {@link KafkaRaftClient} in <b>observer mode</b> to pull committed {@code __cluster_metadata}
 * records and receive them via {@link RaftClientListener#handleCommit}, reconciling its local
 * {@link MetadataImage} and {@link ReplicaManager} without {@code UpdateMetadata} or
 * {@code LeaderAndIsr} push RPCs.
 */
public class KRaftBrokerServer extends Replica implements RaftClientListener {

    private static final Logger logger = LoggerFactory.getLogger(KRaftBrokerServer.class);

    private static final int REGISTER_RETRY_TICKS = 5;
    private static final int HEARTBEAT_INTERVAL_TICKS = 8;
    private static final int INFLIGHT_TIMEOUT_TICKS = 15;

    private final Config config;
    private final List<ProcessId> controllerIds;
    private final KafkaRaftClient raftClient;
    private final ReplicaManager replicaManager;
    private final MetadataImage metadataImage = new MetadataImage();

    private ProcessId knownLeader;
    private int controllerCursor = 0;
    private int knownControllerEpoch = 0;

    private boolean registered = false;
    private boolean fenced = false;
    private long brokerEpoch = -1L;
    private boolean registerInFlight = false;
    private long registerSentTick = 0;
    private int ticksSinceRegisterAttempt = REGISTER_RETRY_TICKS;
    private int ticksSinceHeartbeat = 0;

    private final Set<TopicAndPartition> dataFetchInFlight = ConcurrentHashMap.newKeySet();
    private long currentTick = 0;

    public KRaftBrokerServer(
            List<ProcessId> allClusterNodes,
            List<ProcessId> controllerIds,
            ProcessParams processParams,
            Config config
    ) {
        super(allClusterNodes, processParams);
        this.controllerIds = List.copyOf(controllerIds);
        this.config = config;
        this.replicaManager = new ReplicaManager(config);
        this.raftClient = new KafkaRaftClient(processParams, this.controllerIds, null, 0);
        this.raftClient.register(this);
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        return Map.ofEntries(
                Map.entry(KRaftMessageTypes.REGISTER_BROKER_RESPONSE, this::handleRegisterBrokerResponse),
                Map.entry(KRaftMessageTypes.BROKER_HEARTBEAT_RESPONSE, this::handleBrokerHeartbeatResponse),
                Map.entry(KRaftMessageTypes.KRAFT_FETCH_RESPONSE, msg -> raftClient.handleKRaftFetchResponse(msg)),
                Map.entry(BrokerServer.PRODUCE, this::handleProduce),
                Map.entry(BrokerServer.PRODUCE_RESPONSE, msg -> {}),
                Map.entry(BrokerServer.FETCH, this::handleDataFetch),
                Map.entry(BrokerServer.FETCH_RESPONSE, this::handleDataFetchResponse)
        );
    }

    @Override
    protected TickCompletableFuture<?> onStart() {
        return raftClient.onStart();
    }

    @Override
    protected void onTick() {
        currentTick++;
        super.onTick();

        raftClient.onTick();

        if (!registered && !fenced) {
            maybeRegisterBroker();
        } else if (registered && !fenced) {
            maybeSendHeartbeat();
        }

        maybeFetchFromPartitionLeaders();
    }

    // ========== RaftClientListener (OBSERVER METADATA REPLAY) ==========

    @Override
    public void handleLeaderChange(LeaderAndEpoch leaderAndEpoch) {
        if (leaderAndEpoch.leaderId() != null) {
            knownLeader = leaderAndEpoch.leaderId();
        }
        knownControllerEpoch = Math.max(knownControllerEpoch, leaderAndEpoch.epoch());
    }

    @Override
    public void handleCommit(int offset, int epoch, MetadataRecord record) {
        metadataImage.apply(offset, record);
        reconcileRecord(record);
    }

    private void reconcileRecord(MetadataRecord record) {
        if (record instanceof MetadataRecord.PartitionRecord p) {
            int myId = config.getBrokerId();
            if (!p.replicas().contains(myId)) {
                return;
            }
            TopicAndPartition tp = new TopicAndPartition(p.topicName(), p.partitionId());
            MetadataImage.PartitionRegistration reg = metadataImage.partition(tp);
            if (reg == null) {
                return;
            }
            if (p.leaderId() == myId) {
                replicaManager.makeLeader(tp, reg.toPartitionStateInfo(metadataImage.allBrokers()));
            } else if (p.leaderId() >= 0) {
                replicaManager.makeFollower(tp, p.leaderId());
            }
        } else if (record instanceof MetadataRecord.FenceBrokerRecord f) {
            if (f.brokerId() == config.getBrokerId() && f.brokerEpoch() >= brokerEpoch) {
                fenced = true;
                registered = false;
            }
        }
    }

    // ========== CONTROLLER REGISTRATION & HEARTBEATS ==========

    private ProcessId targetController() {
        if (knownLeader != null) {
            return knownLeader;
        }
        return controllerIds.get(controllerCursor % controllerIds.size());
    }

    private void redirectOrRotateController(ProcessId suggestedLeader) {
        if (suggestedLeader != null) {
            knownLeader = suggestedLeader;
        } else {
            knownLeader = null;
            controllerCursor = (controllerCursor + 1) % controllerIds.size();
        }
    }

    private void maybeRegisterBroker() {
        if (registerInFlight) {
            if (currentTick - registerSentTick >= INFLIGHT_TIMEOUT_TICKS) {
                registerInFlight = false;
                redirectOrRotateController(null);
            } else {
                return;
            }
        }
        ticksSinceRegisterAttempt++;
        if (ticksSinceRegisterAttempt < REGISTER_RETRY_TICKS) {
            return;
        }
        ticksSinceRegisterAttempt = 0;
        registerInFlight = true;
        registerSentTick = currentTick;
        RegisterBrokerRequest req = new RegisterBrokerRequest(
                config.getBrokerId(), config.getHostName(), config.getPort()
        );
        send(createMessage(targetController(), "reg-" + id + "-" + currentTick, req, KRaftMessageTypes.REGISTER_BROKER_REQUEST));
    }

    private void handleRegisterBrokerResponse(Message message) {
        registerInFlight = false;
        RegisterBrokerResponse resp = deserializePayload(message.payload(), RegisterBrokerResponse.class);
        if (!resp.success()) {
            redirectOrRotateController(resp.leaderId());
            return;
        }
        registered = true;
        fenced = false;
        brokerEpoch = resp.brokerEpoch();
        if (resp.leaderId() != null) {
            knownLeader = resp.leaderId();
        }
        ticksSinceHeartbeat = 0;
    }

    private void maybeSendHeartbeat() {
        ticksSinceHeartbeat++;
        if (ticksSinceHeartbeat < HEARTBEAT_INTERVAL_TICKS) {
            return;
        }
        ticksSinceHeartbeat = 0;
        BrokerHeartbeatRequest req = new BrokerHeartbeatRequest(
                config.getBrokerId(), brokerEpoch, metadataImage.highestOffset()
        );
        send(createMessage(targetController(), "hb-" + id + "-" + currentTick, req, KRaftMessageTypes.BROKER_HEARTBEAT_REQUEST));
    }

    private void handleBrokerHeartbeatResponse(Message message) {
        BrokerHeartbeatResponse resp = deserializePayload(message.payload(), BrokerHeartbeatResponse.class);
        if (!resp.success()) {
            redirectOrRotateController(resp.leaderId());
            return;
        }
        if (resp.leaderId() != null) {
            knownLeader = resp.leaderId();
        }
        knownControllerEpoch = Math.max(knownControllerEpoch, resp.controllerEpoch());
        if (resp.fenced()) {
            fenced = true;
            registered = false;
        }
    }

    // ========== DATA PLANE: PRODUCE & FETCH (REUSED FROM kafkalite) ==========

    private void handleProduce(Message message) {
        ProduceRequest request = deserializePayload(message.payload(), ProduceRequest.class);
        try {
            long offset = replicaManager.append(request.topicAndPartition(), request.message());
            ProduceResponse response = new ProduceResponse(request.topicAndPartition(), offset);
            messageBus.sendMessage(createResponseMessage(message, response, BrokerServer.PRODUCE_RESPONSE));
        } catch (Exception e) {
            logger.warn("{}: produce failed for {}", id, request.topicAndPartition(), e);
        }
    }

    private void handleDataFetch(Message message) {
        FetchRequest request = deserializePayload(message.payload(), FetchRequest.class);
        TopicAndPartition tp = request.topicAndPartition();
        Partition partition = replicaManager.getPartition(tp);
        if (partition == null || !partition.isLeader()) {
            FetchResponse response = new FetchResponse(tp, List.of(), 0L, FetchResponse.NOT_LEADER_FOR_PARTITION);
            try {
                messageBus.sendMessage(createResponseMessage(message, response, BrokerServer.FETCH_RESPONSE));
            } catch (IOException ignored) {
            }
            return;
        }
        try {
            List<kafkalite.api.Message> records = partition.read(request.offset(), request.fetchIsolation());
            if (request.isFromFollower() && request.offset() >= 1) {
                partition.updateReplicaOffset(request.replicaId(), request.offset() - 1);
            }
            FetchResponse response = new FetchResponse(tp, records, partition.highWatermark());
            messageBus.sendMessage(createResponseMessage(message, response, BrokerServer.FETCH_RESPONSE));
        } catch (Exception e) {
            logger.warn("{}: fetch failed for {}", id, tp, e);
        }
    }

    private void handleDataFetchResponse(Message message) {
        FetchResponse response = deserializePayload(message.payload(), FetchResponse.class);
        TopicAndPartition tp = response.topicAndPartition();
        dataFetchInFlight.remove(tp);
        Partition partition = replicaManager.getPartition(tp);
        if (partition == null || partition.isLeader()) {
            return;
        }
        try {
            for (kafkalite.api.Message msg : response.messages()) {
                partition.append(msg);
            }
            partition.setHighWatermark(response.highWatermark());
        } catch (Exception e) {
            logger.warn("{}: error applying fetched records for {}", id, tp, e);
        }
    }

    private void maybeFetchFromPartitionLeaders() {
        for (Map.Entry<TopicAndPartition, Integer> entry : replicaManager.followerPartitions().entrySet()) {
            TopicAndPartition tp = entry.getKey();
            if (dataFetchInFlight.contains(tp)) {
                continue;
            }
            int leaderId = entry.getValue();
            Partition partition = replicaManager.getPartition(tp);
            if (partition == null) {
                continue;
            }
            long nextOffset = partition.lastOffset() + 1;
            FetchRequest req = new FetchRequest(tp, nextOffset, config.getBrokerId(), FetchIsolation.LOG_END);
            ProcessId target = processIdForBroker(leaderId);
            try {
                messageBus.sendMessage(createMessage(target, "data-fetch-" + tp + "-" + nextOffset, req, BrokerServer.FETCH));
                dataFetchInFlight.add(tp);
            } catch (IOException e) {
                logger.warn("{}: failed sending fetch to leader {}", id, target, e);
            }
        }
    }

    public ProcessId processIdForBroker(int brokerId) {
        ProcessId expected = ProcessId.of("broker-" + brokerId);
        for (ProcessId p : getAllNodes()) {
            if (p.equals(expected)) {
                return p;
            }
        }
        return expected;
    }

    // ========== INSPECTION ==========

    public KafkaRaftClient raftClient() {
        return raftClient;
    }

    public boolean isRegistered() {
        return registered;
    }

    public boolean isFenced() {
        return fenced;
    }

    public long brokerEpoch() {
        return brokerEpoch;
    }

    public int knownControllerEpoch() {
        return knownControllerEpoch;
    }

    public ProcessId knownLeader() {
        return knownLeader;
    }

    public MetadataImage metadataImage() {
        return metadataImage;
    }

    public List<Broker> aliveBrokers() {
        return metadataImage.aliveBrokers();
    }

    public Set<Integer> aliveBrokerIds() {
        return metadataImage.aliveBrokerIds();
    }

    public ReplicaManager replicaManager() {
        return replicaManager;
    }

    public Partition getPartition(TopicAndPartition tp) {
        return replicaManager.getPartition(tp);
    }

    public int getLeaderFor(TopicAndPartition tp) {
        MetadataImage.PartitionRegistration reg = metadataImage.partition(tp);
        return reg != null ? reg.leaderId() : -1;
    }

    @Override
    public void close() throws Exception {
        replicaManager.close();
        super.close();
    }
}
