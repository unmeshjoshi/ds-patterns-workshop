package kafkalitekraft.controller;

import com.tickloom.ProcessId;
import kafkalite.cluster.Broker;
import kafkalite.common.ReplicaAssigner;
import kafkalite.common.TopicAndPartition;
import kafkalite.zookeeper.PartitionInfo;
import kafkalitekraft.controller.messages.BrokerHeartbeatRequest;
import kafkalitekraft.controller.messages.BrokerHeartbeatResponse;
import kafkalitekraft.controller.messages.CreateTopicRequest;
import kafkalitekraft.controller.messages.CreateTopicResponse;
import kafkalitekraft.controller.messages.RegisterBrokerRequest;
import kafkalitekraft.controller.messages.RegisterBrokerResponse;
import kafkalitekraft.metadata.MetadataImage;
import kafkalitekraft.metadata.MetadataRecord;
import kafkalitekraft.raft.KafkaRaftClient;
import kafkalitekraft.raft.LeaderAndEpoch;
import kafkalitekraft.raft.RaftClientListener;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Mirrors {@code org.apache.kafka.controller.QuorumController}: the active/standby controller
 * state machine decoupled from Raft consensus via {@link KafkaRaftClient} and {@link RaftClientListener}.
 *
 * <p>Handles broker registration, heartbeat lease tracking, broker fencing + partition failover,
 * and topic creation by appending {@link MetadataRecord}s through {@link KafkaRaftClient#scheduleAppend}.
 * State is mutated only when records come back committed through {@link #handleCommit}.
 */
public class QuorumController implements RaftClientListener {

    public static final int DEFAULT_BROKER_SESSION_TIMEOUT_TICKS = 40;

    private final ProcessId id;
    private final KafkaRaftClient raftClient;
    private final int brokerSessionTimeoutTicks;
    private final ReplicaAssigner replicaAssigner = new ReplicaAssigner();

    private final MetadataImage metadataImage = new MetadataImage();
    private final Map<Integer, Runnable> onCommitCallbacks = new HashMap<>();
    private final Map<Integer, Long> lastBrokerHeartbeatTick = new HashMap<>();
    private final Set<Integer> fencingInProgress = new HashSet<>();

    private boolean active = false;
    private int activeEpoch = 0;
    private long currentTick = 0;

    public QuorumController(ProcessId id, KafkaRaftClient raftClient, int brokerSessionTimeoutTicks) {
        this.id = id;
        this.raftClient = raftClient;
        this.brokerSessionTimeoutTicks = brokerSessionTimeoutTicks;
    }

    /** Clears volatile state on process start/restart before WAL replay via {@link KafkaRaftClient}. */
    public void reset() {
        metadataImage.clear();
        onCommitCallbacks.clear();
        lastBrokerHeartbeatTick.clear();
        fencingInProgress.clear();
        active = false;
        activeEpoch = 0;
    }

    public void onTick() {
        currentTick++;
        if (active) {
            checkBrokerHeartbeatTimeouts();
        }
    }

    // ========== RaftClientListener ==========

    @Override
    public void handleLeaderChange(LeaderAndEpoch leaderAndEpoch) {
        boolean nowActive = leaderAndEpoch.isLeader(id);
        if (nowActive && !active) {
            active = true;
            activeEpoch = leaderAndEpoch.epoch();
            fencingInProgress.clear();
            // Grant a fresh lease window to already-registered brokers on controller failover
            for (Broker broker : metadataImage.aliveBrokers()) {
                lastBrokerHeartbeatTick.put(broker.id(), currentTick);
            }
        } else if (!nowActive && active) {
            active = false;
            activeEpoch = 0;
            onCommitCallbacks.clear();
            fencingInProgress.clear();
        }
    }

    @Override
    public void handleCommit(int offset, int epoch, MetadataRecord record) {
        metadataImage.apply(offset, record);
        if (record instanceof MetadataRecord.RegisterBrokerRecord r) {
            fencingInProgress.remove(r.brokerId());
            if (active) {
                lastBrokerHeartbeatTick.putIfAbsent(r.brokerId(), currentTick);
            }
        } else if (record instanceof MetadataRecord.FenceBrokerRecord f) {
            fencingInProgress.remove(f.brokerId());
        }
        Runnable callback = onCommitCallbacks.remove(offset);
        if (callback != null) {
            callback.run();
        }
    }

    // ========== CONTROLLER RPCs ==========

    public void registerBroker(RegisterBrokerRequest req, Consumer<RegisterBrokerResponse> reply) {
        if (!active) {
            reply.accept(RegisterBrokerResponse.notLeader(raftClient.currentLeader()));
            return;
        }
        long brokerEpoch = raftClient.nextOffset();
        MetadataRecord.RegisterBrokerRecord record = new MetadataRecord.RegisterBrokerRecord(
                req.brokerId(), req.host(), req.port(), brokerEpoch
        );
        lastBrokerHeartbeatTick.put(req.brokerId(), currentTick);
        int offset = raftClient.scheduleAppend(activeEpoch, record);
        onCommitCallbacks.put(offset, () -> reply.accept(RegisterBrokerResponse.ok(brokerEpoch, id)));
    }

    public BrokerHeartbeatResponse brokerHeartbeat(BrokerHeartbeatRequest req) {
        if (!active) {
            return BrokerHeartbeatResponse.notLeader(raftClient.currentLeader(), raftClient.currentEpoch());
        }
        boolean fenced = metadataImage.isFenced(req.brokerId())
                || metadataImage.brokerEpoch(req.brokerId()) > req.brokerEpoch();
        if (!fenced) {
            lastBrokerHeartbeatTick.put(req.brokerId(), currentTick);
        }
        return BrokerHeartbeatResponse.ok(fenced, id, activeEpoch);
    }

    public void createTopic(CreateTopicRequest req, Consumer<CreateTopicResponse> reply) {
        if (!active) {
            reply.accept(CreateTopicResponse.notLeader(req.topicName(), raftClient.currentLeader()));
            return;
        }
        List<Broker> aliveBrokers = metadataImage.aliveBrokers();
        if (aliveBrokers.size() < req.replicationFactor()) {
            reply.accept(CreateTopicResponse.fail(
                    req.topicName(),
                    "Replication factor " + req.replicationFactor() + " exceeds alive brokers " + aliveBrokers.size(),
                    id
            ));
            return;
        }

        List<Integer> aliveBrokerIds = aliveBrokers.stream().map(Broker::id).toList();
        List<PartitionInfo> assignment = replicaAssigner.assignReplicasToBrokers(
                        aliveBrokerIds, req.numPartitions(), req.replicationFactor())
                .stream()
                .sorted(Comparator.comparingInt(PartitionInfo::partitionId))
                .toList();

        int lastOffset = raftClient.scheduleAppend(
                activeEpoch,
                new MetadataRecord.TopicRecord(req.topicName(), req.numPartitions(), req.replicationFactor())
        );
        for (PartitionInfo p : assignment) {
            List<Integer> replicaIds = p.brokerIds();
            int leaderId = replicaIds.get(0);
            lastOffset = raftClient.scheduleAppend(
                    activeEpoch,
                    new MetadataRecord.PartitionRecord(
                            req.topicName(), p.partitionId(), leaderId, replicaIds, replicaIds, 1
                    )
            );
        }

        onCommitCallbacks.put(lastOffset, () -> reply.accept(CreateTopicResponse.ok(req.topicName(), id)));
    }

    // ========== BROKER LEASE EXPIRY & PARTITION FAILOVER ==========

    private void checkBrokerHeartbeatTimeouts() {
        for (Broker broker : metadataImage.aliveBrokers()) {
            int brokerId = broker.id();
            if (fencingInProgress.contains(brokerId)) {
                continue;
            }
            long lastSeen = lastBrokerHeartbeatTick.getOrDefault(brokerId, currentTick);
            if (currentTick - lastSeen >= brokerSessionTimeoutTicks) {
                fencingInProgress.add(brokerId);
                long epoch = metadataImage.brokerEpoch(brokerId);
                raftClient.scheduleAppend(activeEpoch, new MetadataRecord.FenceBrokerRecord(brokerId, epoch));
                failoverPartitionsForFencedBroker(brokerId);
            }
        }
    }

    private void failoverPartitionsForFencedBroker(int fencedBrokerId) {
        for (MetadataImage.PartitionRegistration reg : metadataImage.partitions().values()) {
            if (!reg.replicas().contains(fencedBrokerId)) {
                continue;
            }
            List<Integer> newIsr = reg.isr().stream()
                    .filter(b -> b != fencedBrokerId && !metadataImage.isFenced(b))
                    .toList();
            int newLeader = reg.leaderId();
            int newLeaderEpoch = reg.leaderEpoch();
            if (reg.leaderId() == fencedBrokerId) {
                newLeader = newIsr.isEmpty() ? -1 : newIsr.get(0);
                newLeaderEpoch = reg.leaderEpoch() + 1;
            }
            TopicAndPartition tp = reg.topicPartition();
            raftClient.scheduleAppend(
                    activeEpoch,
                    new MetadataRecord.PartitionRecord(
                            tp.topic(), tp.partition(), newLeader, reg.replicas(), newIsr, newLeaderEpoch
                    )
            );
        }
    }

    public boolean isActive() {
        return active;
    }

    public MetadataImage metadataImage() {
        return metadataImage;
    }
}
