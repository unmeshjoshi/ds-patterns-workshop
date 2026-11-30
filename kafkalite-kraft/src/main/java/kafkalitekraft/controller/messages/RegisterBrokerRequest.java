package kafkalitekraft.controller.messages;

/** Sent by a broker to the active KRaft controller to register itself in {@code __cluster_metadata}. */
public record RegisterBrokerRequest(
        int brokerId,
        String host,
        int port
) {
}
