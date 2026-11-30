package kafkalitekraft.controller.messages;

/**
 * Periodic lease renewal from a broker to the active KRaft controller.
 * Replaces ZooKeeper's ephemeral {@code /brokers/ids/<id>} TCP session heartbeat.
 */
public record BrokerHeartbeatRequest(
        int brokerId,
        long brokerEpoch,
        int currentMetadataOffset
) {
}
