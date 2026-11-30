package kafkalitekraft.controller;

import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.Replica;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import kafkalitekraft.controller.messages.BrokerHeartbeatRequest;
import kafkalitekraft.controller.messages.BrokerHeartbeatResponse;
import kafkalitekraft.controller.messages.CreateTopicRequest;
import kafkalitekraft.controller.messages.RegisterBrokerRequest;
import kafkalitekraft.metadata.MetadataImage;
import kafkalitekraft.raft.KafkaRaftClient;
import kafkalitekraft.raft.LogEntry;
import kafkalitekraft.raft.RaftState;
import kafkalitekraft.raft.messages.KRaftMessageTypes;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Mirrors {@code kafka.server.ControllerServer}: a TickLoom {@link Replica} process that wires
 * {@link KafkaRaftClient} (voter mode) to {@link QuorumController}.
 */
public class ControllerServer extends Replica {

    private final KafkaRaftClient raftClient;
    private final QuorumController controller;

    public ControllerServer(
            List<ProcessId> allClusterNodes,
            List<ProcessId> voterIds,
            ProcessParams processParams,
            Path dataDir,
            int electionTimeoutTicks
    ) {
        this(allClusterNodes, voterIds, processParams, dataDir, electionTimeoutTicks,
                QuorumController.DEFAULT_BROKER_SESSION_TIMEOUT_TICKS);
    }

    public ControllerServer(
            List<ProcessId> allClusterNodes,
            List<ProcessId> voterIds,
            ProcessParams processParams,
            Path dataDir,
            int electionTimeoutTicks,
            int brokerSessionTimeoutTicks
    ) {
        super(allClusterNodes, processParams);
        this.raftClient = KafkaRaftClient.forVoter(processParams, voterIds, dataDir, electionTimeoutTicks);
        this.controller = new QuorumController(id, raftClient, brokerSessionTimeoutTicks);
        this.raftClient.register(controller);
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        return Map.ofEntries(
                Map.entry(KRaftMessageTypes.REQUEST_VOTE_REQUEST, msg -> raftClient.handleRequestVoteRequest(msg)),
                Map.entry(KRaftMessageTypes.REQUEST_VOTE_RESPONSE, msg -> raftClient.handleRequestVoteResponse(msg)),
                Map.entry(KRaftMessageTypes.BEGIN_QUORUM_EPOCH_REQUEST, msg -> raftClient.handleBeginQuorumEpochRequest(msg)),
                Map.entry(KRaftMessageTypes.BEGIN_QUORUM_EPOCH_RESPONSE, msg -> raftClient.handleBeginQuorumEpochResponse(msg)),
                Map.entry(KRaftMessageTypes.KRAFT_FETCH_REQUEST, msg -> raftClient.handleKRaftFetchRequest(msg)),
                Map.entry(KRaftMessageTypes.KRAFT_FETCH_RESPONSE, msg -> raftClient.handleKRaftFetchResponse(msg)),
                Map.entry(KRaftMessageTypes.REGISTER_BROKER_REQUEST, this::handleRegisterBrokerRequest),
                Map.entry(KRaftMessageTypes.BROKER_HEARTBEAT_REQUEST, this::handleBrokerHeartbeatRequest),
                Map.entry(KRaftMessageTypes.CREATE_TOPIC_REQUEST, this::handleCreateTopicRequest)
        );
    }

    @Override
    protected TickCompletableFuture<?> onStart() {
        controller.reset();
        return raftClient.onStart();
    }

    @Override
    protected void onTick() {
        super.onTick();
        raftClient.onTick();
        controller.onTick();
    }

    private void handleRegisterBrokerRequest(Message message) {
        RegisterBrokerRequest req = deserializePayload(message.payload(), RegisterBrokerRequest.class);
        controller.registerBroker(req, resp ->
                send(createMessage(message.source(), message.correlationId(), resp, KRaftMessageTypes.REGISTER_BROKER_RESPONSE)));
    }

    private void handleBrokerHeartbeatRequest(Message message) {
        BrokerHeartbeatRequest req = deserializePayload(message.payload(), BrokerHeartbeatRequest.class);
        BrokerHeartbeatResponse resp = controller.brokerHeartbeat(req);
        send(createMessage(message.source(), message.correlationId(), resp, KRaftMessageTypes.BROKER_HEARTBEAT_RESPONSE));
    }

    private void handleCreateTopicRequest(Message message) {
        CreateTopicRequest req = deserializePayload(message.payload(), CreateTopicRequest.class);
        controller.createTopic(req, resp ->
                send(createMessage(message.source(), message.correlationId(), resp, KRaftMessageTypes.CREATE_TOPIC_RESPONSE)));
    }

    // ========== INSPECTION ==========

    public KafkaRaftClient raftClient() {
        return raftClient;
    }

    public QuorumController controller() {
        return controller;
    }

    public boolean isLeader() {
        return raftClient.isLeader();
    }

    public RaftState raftState() {
        return raftClient.raftState();
    }

    public int currentEpoch() {
        return raftClient.currentEpoch();
    }

    public ProcessId currentLeader() {
        return raftClient.currentLeader();
    }

    public int commitIndex() {
        return raftClient.commitIndex();
    }

    public int lastApplied() {
        return raftClient.lastApplied();
    }

    public int logSize() {
        return raftClient.logSize();
    }

    public LogEntry logEntry(int index) {
        return raftClient.logEntry(index);
    }

    public MetadataImage metadataImage() {
        return controller.metadataImage();
    }

    @Override
    public void close() throws Exception {
        raftClient.close();
        super.close();
    }
}
