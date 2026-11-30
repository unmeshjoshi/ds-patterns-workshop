package kafkalitekraft.controller.messages;

/** Admin RPC to create a topic via the active KRaft controller. */
public record CreateTopicRequest(
        String topicName,
        int numPartitions,
        int replicationFactor
) {
}
