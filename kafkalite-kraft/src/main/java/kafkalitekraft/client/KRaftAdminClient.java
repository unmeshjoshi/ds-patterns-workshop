package kafkalitekraft.client;

import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.algorithms.replication.ClusterClient;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import kafkalite.api.FetchIsolation;
import kafkalite.api.FetchRequest;
import kafkalite.api.FetchResponse;
import kafkalite.api.ProduceRequest;
import kafkalite.api.ProduceResponse;
import kafkalite.common.TopicAndPartition;
import kafkalite.server.BrokerServer;
import kafkalitekraft.controller.messages.CreateTopicRequest;
import kafkalitekraft.controller.messages.CreateTopicResponse;
import kafkalitekraft.raft.messages.KRaftMessageTypes;

import java.util.List;
import java.util.Map;

/**
 * TickLoom client for KRaft admin ({@code CreateTopic}) and data-plane ({@code Produce}, {@code Fetch}) operations.
 */
public class KRaftAdminClient extends ClusterClient {

    public KRaftAdminClient(List<ProcessId> replicaEndpoints, ProcessParams processParams) {
        super(replicaEndpoints, processParams);
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        return Map.of(
                KRaftMessageTypes.CREATE_TOPIC_RESPONSE, this::handleCreateTopicResponse,
                BrokerServer.PRODUCE_RESPONSE, this::handleProduceResponse,
                BrokerServer.FETCH_RESPONSE, this::handleFetchResponse
        );
    }

    public TickCompletableFuture<CreateTopicResponse> createTopic(
            ProcessId controllerId, String topicName, int numPartitions, int replicationFactor) {
        return sendRequest(
                new CreateTopicRequest(topicName, numPartitions, replicationFactor),
                controllerId,
                KRaftMessageTypes.CREATE_TOPIC_REQUEST
        );
    }

    public TickCompletableFuture<ProduceResponse> produce(
            ProcessId brokerId, TopicAndPartition tp, kafkalite.api.Message message) {
        return sendRequest(
                new ProduceRequest(tp, message),
                brokerId,
                BrokerServer.PRODUCE
        );
    }

    public TickCompletableFuture<FetchResponse> fetch(
            ProcessId brokerId, TopicAndPartition tp, long offset, FetchIsolation isolation) {
        return sendRequest(
                new FetchRequest(tp, offset, -1, isolation),
                brokerId,
                BrokerServer.FETCH
        );
    }

    private void handleCreateTopicResponse(Message message) {
        CreateTopicResponse resp = deserializePayload(message.payload(), CreateTopicResponse.class);
        handleResponse(message.correlationId(), resp, message.source());
    }

    private void handleProduceResponse(Message message) {
        ProduceResponse resp = deserializePayload(message.payload(), ProduceResponse.class);
        handleResponse(message.correlationId(), resp, message.source());
    }

    private void handleFetchResponse(Message message) {
        FetchResponse resp = deserializePayload(message.payload(), FetchResponse.class);
        handleResponse(message.correlationId(), resp, message.source());
    }
}
