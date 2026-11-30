package kafkalitekraft.metadata;

import kafkalite.cluster.Broker;
import kafkalite.cluster.PartitionStateInfo;
import kafkalite.common.TopicAndPartition;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Materialized cluster metadata view built strictly by replaying committed {@link MetadataRecord}s
 * from the {@code __cluster_metadata} Raft log.
 *
 * <p>Mirrors Apache Kafka's {@code org.apache.kafka.image.MetadataImage}. Both the active controller,
 * standby controllers, and every broker maintain their own {@code MetadataImage} by applying the
 * same committed log sequence.
 */
public class MetadataImage {

    public record BrokerRegistration(Broker broker, long brokerEpoch, boolean fenced) {
    }

    public record PartitionRegistration(
            TopicAndPartition topicPartition,
            int leaderId,
            List<Integer> replicas,
            List<Integer> isr,
            int leaderEpoch
    ) {
        public PartitionStateInfo toPartitionStateInfo(Map<Integer, BrokerRegistration> brokers) {
            List<Broker> replicaBrokers = replicas.stream()
                    .map(id -> {
                        BrokerRegistration reg = brokers.get(id);
                        return reg != null ? reg.broker() : new Broker(id, "localhost", 9090 + id);
                    })
                    .toList();
            return new PartitionStateInfo(leaderId, replicaBrokers);
        }
    }

    private final Map<Integer, BrokerRegistration> brokers = new LinkedHashMap<>();
    private final Map<String, MetadataRecord.TopicRecord> topics = new LinkedHashMap<>();
    private final Map<TopicAndPartition, PartitionRegistration> partitions = new LinkedHashMap<>();
    private int highestOffset = 0;

    public void apply(int offset, MetadataRecord record) {
        if (offset <= highestOffset) {
            return;
        }
        if (record instanceof MetadataRecord.RegisterBrokerRecord r) {
            Broker broker = new Broker(r.brokerId(), r.host(), r.port());
            brokers.put(r.brokerId(), new BrokerRegistration(broker, r.brokerEpoch(), false));
        } else if (record instanceof MetadataRecord.FenceBrokerRecord f) {
            BrokerRegistration existing = brokers.get(f.brokerId());
            if (existing != null && existing.brokerEpoch() <= f.brokerEpoch()) {
                brokers.put(f.brokerId(), new BrokerRegistration(existing.broker(), existing.brokerEpoch(), true));
            }
        } else if (record instanceof MetadataRecord.TopicRecord t) {
            topics.put(t.topicName(), t);
        } else if (record instanceof MetadataRecord.PartitionRecord p) {
            TopicAndPartition tp = new TopicAndPartition(p.topicName(), p.partitionId());
            partitions.put(tp, new PartitionRegistration(tp, p.leaderId(), p.replicas(), p.isr(), p.leaderEpoch()));
        }
        highestOffset = offset;
    }

    public void clear() {
        brokers.clear();
        topics.clear();
        partitions.clear();
        highestOffset = 0;
    }

    public List<Broker> aliveBrokers() {
        return brokers.values().stream()
                .filter(reg -> !reg.fenced())
                .map(BrokerRegistration::broker)
                .sorted(Comparator.comparingInt(Broker::id))
                .toList();
    }

    public Set<Integer> aliveBrokerIds() {
        Set<Integer> ids = new TreeSet<>();
        for (BrokerRegistration reg : brokers.values()) {
            if (!reg.fenced()) {
                ids.add(reg.broker().id());
            }
        }
        return ids;
    }

    public boolean isFenced(int brokerId) {
        BrokerRegistration reg = brokers.get(brokerId);
        return reg == null || reg.fenced();
    }

    public long brokerEpoch(int brokerId) {
        BrokerRegistration reg = brokers.get(brokerId);
        return reg != null ? reg.brokerEpoch() : -1L;
    }

    public Map<Integer, BrokerRegistration> allBrokers() {
        return Map.copyOf(brokers);
    }

    public Set<String> topicNames() {
        return Set.copyOf(topics.keySet());
    }

    public Map<TopicAndPartition, PartitionRegistration> partitions() {
        return Map.copyOf(partitions);
    }

    public PartitionRegistration partition(TopicAndPartition tp) {
        return partitions.get(tp);
    }

    public int highestOffset() {
        return highestOffset;
    }
}
