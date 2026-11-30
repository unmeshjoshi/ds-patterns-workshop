package kafkalitekraft.metadata;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.List;

/**
 * Immutable records appended to the {@code __cluster_metadata} KRaft log.
 *
 * <p>Mirrors Apache Kafka's KRaft metadata records ({@code RegisterBrokerRecord},
 * {@code FenceBrokerRecord}, {@code TopicRecord}, {@code PartitionRecord}).
 * Every broker and standby controller materializes the exact same {@link MetadataImage}
 * by replaying these committed records in offset order — replacing ZooKeeper znodes
 * and push-based {@code UpdateMetadata}/{@code LeaderAndIsr} RPCs.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "@type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = MetadataRecord.NoOpRecord.class, name = "noop"),
        @JsonSubTypes.Type(value = MetadataRecord.RegisterBrokerRecord.class, name = "register_broker"),
        @JsonSubTypes.Type(value = MetadataRecord.FenceBrokerRecord.class, name = "fence_broker"),
        @JsonSubTypes.Type(value = MetadataRecord.TopicRecord.class, name = "topic"),
        @JsonSubTypes.Type(value = MetadataRecord.PartitionRecord.class, name = "partition")
})
public sealed interface MetadataRecord permits
        MetadataRecord.NoOpRecord,
        MetadataRecord.RegisterBrokerRecord,
        MetadataRecord.FenceBrokerRecord,
        MetadataRecord.TopicRecord,
        MetadataRecord.PartitionRecord {

    /** Raft §8 leader no-op appended upon winning election so prior-term entries can commit. */
    record NoOpRecord() implements MetadataRecord {
    }

    /** Registers (or re-registers) a live broker with a monotonic broker epoch. */
    record RegisterBrokerRecord(int brokerId, String host, int port, long brokerEpoch) implements MetadataRecord {
    }

    /** Marks a broker fenced after its heartbeat lease expires. */
    record FenceBrokerRecord(int brokerId, long brokerEpoch) implements MetadataRecord {
    }

    /** Creates a topic in the cluster metadata image. */
    record TopicRecord(String topicName, int numPartitions, int replicationFactor) implements MetadataRecord {
    }

    /**
     * Declares or updates a partition's leader, replica set, ISR, and leader epoch.
     * Replaces ZooKeeper's {@code /brokers/topics/<t>} plus controller {@code LeaderAndIsr} push RPCs.
     */
    record PartitionRecord(
            String topicName,
            int partitionId,
            int leaderId,
            List<Integer> replicas,
            List<Integer> isr,
            int leaderEpoch
    ) implements MetadataRecord {
        public PartitionRecord {
            replicas = replicas == null ? List.of() : List.copyOf(replicas);
            isr = isr == null ? List.of() : List.copyOf(isr);
        }
    }
}
