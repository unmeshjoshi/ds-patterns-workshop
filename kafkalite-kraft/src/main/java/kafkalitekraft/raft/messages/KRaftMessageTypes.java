package kafkalitekraft.raft.messages;

import com.tickloom.messaging.MessageType;

/**
 * Message types for pull-based KRaft (KIP-500) consensus and controller RPCs.
 */
public final class KRaftMessageTypes {
    private KRaftMessageTypes() {}

    // Election & leader announcement (Raft §5.2 + KIP-500 BeginQuorumEpoch)
    public static final MessageType REQUEST_VOTE_REQUEST = MessageType.of("KRAFT_REQUEST_VOTE_REQUEST");
    public static final MessageType REQUEST_VOTE_RESPONSE = MessageType.of("KRAFT_REQUEST_VOTE_RESPONSE");
    public static final MessageType BEGIN_QUORUM_EPOCH_REQUEST = MessageType.of("KRAFT_BEGIN_QUORUM_EPOCH_REQUEST");
    public static final MessageType BEGIN_QUORUM_EPOCH_RESPONSE = MessageType.of("KRAFT_BEGIN_QUORUM_EPOCH_RESPONSE");

    // Pull-based metadata log replication (used by BOTH controller voters AND broker observers)
    public static final MessageType KRAFT_FETCH_REQUEST = MessageType.of("KRAFT_FETCH_REQUEST");
    public static final MessageType KRAFT_FETCH_RESPONSE = MessageType.of("KRAFT_FETCH_RESPONSE");

    // Controller RPCs (brokers & admin clients -> active controller)
    public static final MessageType REGISTER_BROKER_REQUEST = MessageType.of("KRAFT_REGISTER_BROKER_REQUEST");
    public static final MessageType REGISTER_BROKER_RESPONSE = MessageType.of("KRAFT_REGISTER_BROKER_RESPONSE");
    public static final MessageType BROKER_HEARTBEAT_REQUEST = MessageType.of("KRAFT_BROKER_HEARTBEAT_REQUEST");
    public static final MessageType BROKER_HEARTBEAT_RESPONSE = MessageType.of("KRAFT_BROKER_HEARTBEAT_RESPONSE");
    public static final MessageType CREATE_TOPIC_REQUEST = MessageType.of("KRAFT_CREATE_TOPIC_REQUEST");
    public static final MessageType CREATE_TOPIC_RESPONSE = MessageType.of("KRAFT_CREATE_TOPIC_RESPONSE");
}
