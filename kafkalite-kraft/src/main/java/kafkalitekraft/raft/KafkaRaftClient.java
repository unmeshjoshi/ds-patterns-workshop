package kafkalitekraft.raft;

import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.AsyncQuorumCallback;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageBus;
import com.tickloom.messaging.MessageType;
import com.tickloom.messaging.RequestCallback;
import com.tickloom.messaging.RequestWaitingList;
import com.tickloom.network.MessageCodec;
import com.tickloom.network.PeerType;
import com.tickloom.util.Timeout;
import kafkalitekraft.metadata.MetadataRecord;
import kafkalitekraft.raft.messages.BeginQuorumEpochRequest;
import kafkalitekraft.raft.messages.BeginQuorumEpochResponse;
import kafkalitekraft.raft.messages.KRaftFetchRequest;
import kafkalitekraft.raft.messages.KRaftFetchResponse;
import kafkalitekraft.raft.messages.KRaftMessageTypes;
import kafkalitekraft.raft.messages.RequestVoteRequest;
import kafkalitekraft.raft.messages.RequestVoteResponse;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;

/**
 * Mirrors {@code org.apache.kafka.raft.KafkaRaftClient}: the pull-based Raft engine shared by
 * both controllers (voter mode) and brokers (observer mode).
 *
 * <ul>
 *   <li><b>Voter mode ({@code voterIds.contains(id)}):</b> persists {@code quorum-state} and
 *       {@code metadata.log} synchronously via {@link KafkaMetadataLog}, runs elections
 *       ({@link RequestVoteRequest}) and leader announcements ({@link BeginQuorumEpochRequest}),
 *       serves {@link KRaftFetchRequest} when leader, and pulls from the leader when follower.</li>
 *   <li><b>Observer mode ({@code !voterIds.contains(id)}):</b> never votes or starts elections;
 *       continuously pulls committed {@code __cluster_metadata} records via
 *       {@link KRaftFetchRequest} ({@code isVoter = false}) and delivers them to registered
 *       {@link RaftClientListener}s.</li>
 * </ul>
 */
public class KafkaRaftClient implements AutoCloseable {

    private static final int DEFAULT_FETCH_INTERVAL_TICKS = 3;
    private static final int DEFAULT_FETCH_TIMEOUT_TICKS = 15;
    private static final int DEFAULT_BEGIN_EPOCH_RETRY_TICKS = 10;

    private final ProcessId id;
    private final List<ProcessId> voterIds;
    private final boolean voter;
    private final MessageBus messageBus;
    private final MessageCodec messageCodec;
    private final Path dataDir;
    private final int electionTimeoutTicks;
    private final Random electionJitter;
    private final List<RaftClientListener> listeners = new ArrayList<>();

    // ========== PERSISTENT RAFT STATE (backed synchronously by metadataLog) ==========
    private KafkaMetadataLog metadataLog;
    private int currentEpoch = 0;
    private ProcessId votedFor = null;
    private final List<LogEntry> log = new ArrayList<>();

    // ========== VOLATILE RAFT STATE ==========
    private RaftState state = RaftState.FOLLOWER;
    private ProcessId currentLeader = null;
    private LeaderAndEpoch lastNotifiedLeader = LeaderAndEpoch.UNKNOWN;
    private int commitIndex = 0;
    private int lastApplied = 0;
    private int lastAppliedEpoch = 0;
    private final Map<ProcessId, Integer> matchIndex = new HashMap<>();
    private final RequestWaitingList<String, Object> waitingList =
            new RequestWaitingList<>(DEFAULT_FETCH_TIMEOUT_TICKS);

    // ========== PULL REPLICATION STATE (FOLLOWER & OBSERVER) ==========
    private int voterCursor = 0;
    private boolean fetchInFlight = false;
    private int ticksSinceLastFetch = DEFAULT_FETCH_INTERVAL_TICKS;
    private int ticksSinceBeginEpoch = 0;
    private long currentTick = 0;

    private Timeout electionTimeout;

    public static KafkaRaftClient forVoter(
            ProcessParams processParams,
            List<ProcessId> voterIds,
            Path dataDir,
            int electionTimeoutTicks
    ) {
        Objects.requireNonNull(dataDir, "dataDir is required for voter nodes");
        return new KafkaRaftClient(processParams, voterIds, dataDir, electionTimeoutTicks);
    }

    public static KafkaRaftClient forObserver(
            ProcessParams processParams,
            List<ProcessId> controllerIds
    ) {
        return new KafkaRaftClient(processParams, controllerIds, null, 0);
    }

    private KafkaRaftClient(
            ProcessParams processParams,
            List<ProcessId> voterIds,
            Path dataDir,
            int electionTimeoutTicks
    ) {
        Objects.requireNonNull(processParams, "processParams");
        this.id = Objects.requireNonNull(processParams.id(), "id");
        this.voterIds = List.copyOf(voterIds);
        this.voter = this.voterIds.contains(id);
        this.messageBus = Objects.requireNonNull(processParams.messageBus(), "messageBus");
        this.messageCodec = Objects.requireNonNull(processParams.messageCodec(), "messageCodec");
        this.dataDir = dataDir;
        this.electionTimeoutTicks = electionTimeoutTicks;
        this.electionJitter = new Random(id.hashCode());
        log.add(new LogEntry(0, 0, new MetadataRecord.NoOpRecord()));
        if (voter) {
            this.electionTimeout = newElectionTimeout();
        }
    }

    public void register(RaftClientListener listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Rebuilds persistent Raft state from disk (voters) or resets observer fetch state (brokers). */
    public TickCompletableFuture<?> onStart() {
        closeMetadataLogQuietly();
        currentEpoch = 0;
        votedFor = null;
        log.clear();
        log.add(new LogEntry(0, 0, new MetadataRecord.NoOpRecord()));
        commitIndex = 0;
        lastApplied = 0;
        lastAppliedEpoch = 0;
        waitingList.clear();
        fetchInFlight = false;
        currentLeader = null;
        lastNotifiedLeader = LeaderAndEpoch.UNKNOWN;

        if (!voter) {
            return TickCompletableFuture.completed(null);
        }

        try {
            metadataLog = new KafkaMetadataLog(dataDir, messageCodec);
            KafkaMetadataLog.QuorumStateData saved = metadataLog.readQuorumState();
            currentEpoch = saved.epoch();
            votedFor = saved.votedFor();
            for (LogEntry entry : metadataLog.readAllEntries()) {
                while (log.size() > entry.index()) {
                    log.remove(log.size() - 1);
                }
                log.add(entry);
            }
            becomeFollower(currentEpoch);
            return TickCompletableFuture.completed(null);
        } catch (IOException e) {
            TickCompletableFuture<Void> failed = new TickCompletableFuture<>();
            failed.fail(e);
            return failed;
        }
    }

    public void onTick() {
        currentTick++;
        waitingList.tick();

        if (!voter) {
            maybePullAsObserver();
            return;
        }

        if (metadataLog == null) {
            return;
        }
        electionTimeout.tick();

        if (state == RaftState.LEADER) {
            ticksSinceBeginEpoch++;
            if (ticksSinceBeginEpoch >= DEFAULT_BEGIN_EPOCH_RETRY_TICKS) {
                ticksSinceBeginEpoch = 0;
                broadcastBeginQuorumEpoch();
            }
            return;
        }

        if (state == RaftState.FOLLOWER && currentLeader != null && !currentLeader.equals(id)) {
            maybePullAsFollowerVoter();
        }

        if (electionTimeout.fired()) {
            startElection();
        }
    }

    /**
     * Appends a metadata record on the active leader and flushes it to disk synchronously.
     * Mirrors {@code RaftClient#scheduleAppend}.
     *
     * @return the log offset assigned to this record
     */
    public int scheduleAppend(int expectedEpoch, MetadataRecord record) {
        if (!voter || state != RaftState.LEADER || currentEpoch != expectedEpoch) {
            throw new IllegalStateException("Not leader for epoch " + expectedEpoch);
        }
        return appendLogEntry(record);
    }

    /** Next offset that will be assigned to the next appended record (used as monotonic brokerEpoch). */
    public int nextOffset() {
        return log.size();
    }

    // region Persistence

    private void persistQuorumState() {
        if (!voter || metadataLog == null) {
            return;
        }
        try {
            metadataLog.writeQuorumState(currentEpoch, votedFor);
        } catch (IOException e) {
            throw new RuntimeException(id + ": Failed to persist quorum-state", e);
        }
    }

    private void persistEntry(LogEntry entry) {
        try {
            metadataLog.append(entry);
        } catch (IOException e) {
            throw new RuntimeException(id + ": Failed to append to metadata.log", e);
        }
    }

    private void truncateLogTo(int maxIndexInclusive) {
        int targetSize = Math.max(1, maxIndexInclusive + 1);
        if (log.size() <= targetSize) {
            return;
        }
        while (log.size() > targetSize) {
            log.remove(log.size() - 1);
        }
        try {
            metadataLog.rewrite(log.subList(1, log.size()));
        } catch (IOException e) {
            throw new RuntimeException(id + ": Failed to truncate metadata.log", e);
        }
    }

    // endregion

    // region Pull Replication (Observer & Follower Voter)

    private void maybePull(Runnable sendFetch) {
        if (fetchInFlight) {
            return;
        }
        ticksSinceLastFetch++;
        if (ticksSinceLastFetch < DEFAULT_FETCH_INTERVAL_TICKS) {
            return;
        }
        ticksSinceLastFetch = 0;
        sendFetch.run();
    }

    private void maybePullAsObserver() {
        maybePull(this::sendObserverFetch);
    }

    private void sendObserverFetch() {
        ProcessId target = currentLeader != null ? currentLeader : voterIds.get(voterCursor % voterIds.size());
        KRaftFetchRequest req = new KRaftFetchRequest(
                id, currentEpoch, lastApplied + 1, lastAppliedEpoch, false
        );
        String correlationId = "meta-fetch-" + id + "-" + currentTick;
        fetchInFlight = true;
        waitingList.add(correlationId, new RequestCallback<>() {
            @Override
            public void onResponse(Object response, ProcessId fromNode) {
                handleObserverFetchResponse((KRaftFetchResponse) response, fromNode);
            }

            @Override
            public void onError(Exception error) {
                fetchInFlight = false;
                rotateObserverTarget(null);
            }
        });
        send(target, correlationId, req, KRaftMessageTypes.KRAFT_FETCH_REQUEST);
    }

    private void rotateObserverTarget(ProcessId suggestedLeader) {
        if (suggestedLeader != null) {
            currentLeader = suggestedLeader;
            notifyLeaderChangeIfNeeded();
        } else {
            currentLeader = null;
            voterCursor = (voterCursor + 1) % voterIds.size();
        }
    }

    private void handleObserverFetchResponse(KRaftFetchResponse resp, ProcessId source) {
        fetchInFlight = false;
        if (resp.notLeader()) {
            if (resp.epoch() > currentEpoch) {
                currentEpoch = resp.epoch();
            }
            rotateObserverTarget(resp.leaderId());
            return;
        }
        currentLeader = resp.leaderId() != null ? resp.leaderId() : source;
        currentEpoch = Math.max(currentEpoch, resp.epoch());
        notifyLeaderChangeIfNeeded();

        if (resp.diverging()) {
            lastApplied = Math.max(0, resp.truncateToIndex());
            return;
        }

        commitIndex = Math.max(commitIndex, resp.highWatermark());
        for (LogEntry entry : resp.entries()) {
            if (entry.index() <= lastApplied) {
                continue;
            }
            lastApplied = entry.index();
            lastAppliedEpoch = entry.term();
            notifyCommit(entry.index(), entry.term(), entry.record());
        }
    }

    private void maybePullAsFollowerVoter() {
        maybePull(this::sendVoterFetchToLeader);
    }

    private void sendVoterFetchToLeader() {
        if (currentLeader == null || currentLeader.equals(id)) {
            return;
        }
        int lastIdx = getLastLogIndex();
        int lastEpoch = log.get(lastIdx).term();
        int fetchOffset = lastIdx + 1;
        KRaftFetchRequest req = new KRaftFetchRequest(id, currentEpoch, fetchOffset, lastEpoch, true);
        String correlationId = "kraft-fetch-" + id + "-" + currentTick;
        fetchInFlight = true;
        waitingList.add(correlationId, new RequestCallback<>() {
            @Override
            public void onResponse(Object response, ProcessId fromNode) {
                handleVoterFetchResponse((KRaftFetchResponse) response, fromNode);
            }

            @Override
            public void onError(Exception error) {
                fetchInFlight = false;
            }
        });
        send(currentLeader, correlationId, req, KRaftMessageTypes.KRAFT_FETCH_REQUEST);
    }

    public void handleKRaftFetchRequest(Message message) {
        KRaftFetchRequest req = messageCodec.decode(message.payload(), KRaftFetchRequest.class);

        if (req.epoch() > currentEpoch) {
            becomeFollower(req.epoch());
        }

        if (!voter || state != RaftState.LEADER) {
            sendFetchResponse(message, KRaftFetchResponse.notLeader(currentEpoch, currentLeader, commitIndex));
            return;
        }

        int prevIndex = req.fetchOffset() - 1;
        if (prevIndex > getLastLogIndex()) {
            sendFetchResponse(message, KRaftFetchResponse.diverging(currentEpoch, id, commitIndex, getLastLogIndex()));
            return;
        }
        if (prevIndex > 0 && log.get(prevIndex).term() != req.lastFetchedEpoch()) {
            int conflictTerm = log.get(prevIndex).term();
            int truncateTo = prevIndex - 1;
            while (truncateTo > 0 && log.get(truncateTo).term() == conflictTerm) {
                truncateTo--;
            }
            sendFetchResponse(message, KRaftFetchResponse.diverging(currentEpoch, id, commitIndex, truncateTo));
            return;
        }

        // A voter's fetch at fetchOffset confirms it has persisted entries through prevIndex
        if (req.isVoter() && voterIds.contains(req.replicaId()) && !req.replicaId().equals(id)) {
            matchIndex.put(req.replicaId(), prevIndex);
            updateCommitIndex();
        }

        int maxIndexExclusive = req.isVoter() ? log.size() : Math.min(commitIndex + 1, log.size());
        List<LogEntry> entries = new ArrayList<>();
        for (int i = req.fetchOffset(); i < maxIndexExclusive; i++) {
            entries.add(log.get(i));
        }

        sendFetchResponse(message, KRaftFetchResponse.ok(currentEpoch, id, commitIndex, entries));
    }

    public void handleKRaftFetchResponse(Message message) {
        KRaftFetchResponse resp = messageCodec.decode(message.payload(), KRaftFetchResponse.class);
        waitingList.handleResponse(message.correlationId(), resp, message.source());
    }

    private void handleVoterFetchResponse(KRaftFetchResponse resp, ProcessId source) {
        fetchInFlight = false;

        if (resp.epoch() > currentEpoch) {
            becomeFollower(resp.epoch());
        }

        if (resp.notLeader()) {
            if (resp.leaderId() != null && !resp.leaderId().equals(id)) {
                currentLeader = resp.leaderId();
                notifyLeaderChangeIfNeeded();
            }
            return;
        }

        if (resp.epoch() < currentEpoch || state != RaftState.FOLLOWER) {
            return;
        }

        currentLeader = resp.leaderId() != null ? resp.leaderId() : source;
        notifyLeaderChangeIfNeeded();
        resetElectionTimeout();

        if (resp.diverging()) {
            truncateLogTo(Math.max(0, resp.truncateToIndex()));
            sendVoterFetchToLeader();
            return;
        }

        for (LogEntry newEntry : resp.entries()) {
            int idx = newEntry.index();
            if (idx < log.size()) {
                if (log.get(idx).term() != newEntry.term()) {
                    truncateLogTo(idx - 1);
                    log.add(newEntry);
                    persistEntry(newEntry);
                }
            } else if (idx == log.size()) {
                log.add(newEntry);
                persistEntry(newEntry);
            }
        }

        if (resp.highWatermark() > commitIndex) {
            commitIndex = Math.min(resp.highWatermark(), getLastLogIndex());
            applyCommittedEntries();
        }

        if (!resp.entries().isEmpty() && state == RaftState.FOLLOWER) {
            sendVoterFetchToLeader();
        }
    }

    private void sendFetchResponse(Message requestMessage, KRaftFetchResponse response) {
        send(
                requestMessage.source(),
                requestMessage.correlationId(),
                response,
                KRaftMessageTypes.KRAFT_FETCH_RESPONSE
        );
    }

    // endregion

    // region Elections, BeginQuorumEpoch & State Transitions

    private void broadcastBeginQuorumEpoch() {
        BeginQuorumEpochRequest req = new BeginQuorumEpochRequest(currentEpoch, id);
        for (ProcessId v : voterIds) {
            if (!v.equals(id)) {
                send(v, UUID.randomUUID().toString(), req, KRaftMessageTypes.BEGIN_QUORUM_EPOCH_REQUEST);
            }
        }
    }

    public void handleBeginQuorumEpochRequest(Message message) {
        BeginQuorumEpochRequest req = messageCodec.decode(message.payload(), BeginQuorumEpochRequest.class);
        if (req.leaderEpoch() < currentEpoch) {
            send(message.source(), message.correlationId(),
                    new BeginQuorumEpochResponse(currentEpoch, false), KRaftMessageTypes.BEGIN_QUORUM_EPOCH_RESPONSE);
            return;
        }
        if (req.leaderEpoch() > currentEpoch || state != RaftState.FOLLOWER) {
            becomeFollower(req.leaderEpoch());
        }
        boolean leaderChanged = !Objects.equals(currentLeader, req.leaderId());
        currentLeader = req.leaderId();
        notifyLeaderChangeIfNeeded();
        resetElectionTimeout();

        send(message.source(), message.correlationId(),
                new BeginQuorumEpochResponse(currentEpoch, true), KRaftMessageTypes.BEGIN_QUORUM_EPOCH_RESPONSE);
        if (leaderChanged && state == RaftState.FOLLOWER) {
            fetchInFlight = false;
            sendVoterFetchToLeader();
        }
    }

    public void handleBeginQuorumEpochResponse(Message message) {
        BeginQuorumEpochResponse resp = messageCodec.decode(message.payload(), BeginQuorumEpochResponse.class);
        if (resp.epoch() > currentEpoch) {
            becomeFollower(resp.epoch());
        }
    }

    // ========== REQUEST VOTE (Raft §5.2 & §5.4.1) ==========

    public void handleRequestVoteRequest(Message message) {
        RequestVoteRequest request = messageCodec.decode(message.payload(), RequestVoteRequest.class);

        if (request.epoch() > currentEpoch) {
            becomeFollower(request.epoch());
        }

        boolean termOk = request.epoch() >= currentEpoch;
        boolean notVoted = votedFor == null || votedFor.equals(request.candidateId());
        boolean logUpToDate = isLogUpToDate(request.lastLogIndex(), request.lastLogEpoch());
        boolean voteGranted = termOk && notVoted && logUpToDate;

        if (voteGranted) {
            votedFor = request.candidateId();
            persistQuorumState();
            resetElectionTimeout();
        }

        send(
                message.source(),
                message.correlationId(),
                new RequestVoteResponse(currentEpoch, voteGranted),
                KRaftMessageTypes.REQUEST_VOTE_RESPONSE
        );
    }

    public void handleRequestVoteResponse(Message message) {
        RequestVoteResponse response = messageCodec.decode(message.payload(), RequestVoteResponse.class);
        if (response.epoch() > currentEpoch) {
            becomeFollower(response.epoch());
            return;
        }
        waitingList.handleResponse(message.correlationId(), response, message.source());
    }

    private boolean isLogUpToDate(int candidateLastIndex, int candidateLastEpoch) {
        int myLastIndex = getLastLogIndex();
        int myLastEpoch = getLastLogEpoch();
        return candidateLastEpoch > myLastEpoch
                || (candidateLastEpoch == myLastEpoch && candidateLastIndex >= myLastIndex);
    }

    private void startElection() {
        becomeCandidate();
        votedFor = id;
        persistQuorumState();

        int electionEpoch = currentEpoch;
        AsyncQuorumCallback<RequestVoteResponse> voteQuorum = new AsyncQuorumCallback<>(
                voterIds.size(),
                getMajority(),
                resp -> resp != null && resp.voteGranted()
        );
        voteQuorum.getQuorumFuture().whenComplete((responses, error) -> {
            if (error == null && state == RaftState.CANDIDATE && currentEpoch == electionEpoch) {
                becomeLeader();
            }
        });

        // Count this candidate's own vote
        voteQuorum.onResponse(new RequestVoteResponse(electionEpoch, true), id);

        RequestVoteRequest request = new RequestVoteRequest(
                electionEpoch, id, getLastLogIndex(), getLastLogEpoch()
        );
        for (ProcessId v : voterIds) {
            if (!v.equals(id)) {
                String correlationId = "vote-" + id + "-" + electionEpoch + "-" + v;
                waitingList.add(correlationId, new RequestCallback<>() {
                    @Override
                    public void onResponse(Object response, ProcessId fromNode) {
                        voteQuorum.onResponse((RequestVoteResponse) response, fromNode);
                    }

                    @Override
                    public void onError(Exception error) {
                        voteQuorum.onError(error);
                    }
                });
                send(v, correlationId, request, KRaftMessageTypes.REQUEST_VOTE_REQUEST);
            }
        }
    }

    private void send(ProcessId destination, String correlationId, Object payload, MessageType type) {
        try {
            Message msg = Message.of(id, destination, PeerType.SERVER, type, messageCodec.encode(payload), correlationId);
            messageBus.sendMessage(msg);
        } catch (IOException e) {
            System.err.println(id + ": Failed to send " + type + " to " + destination + ": " + e.getMessage());
        }
    }

    // ========== STATE TRANSITIONS ==========

    private void becomeFollower(int newEpoch) {
        state = RaftState.FOLLOWER;
        if (newEpoch > currentEpoch) {
            currentEpoch = newEpoch;
            votedFor = null;
            persistQuorumState();
        }
        currentLeader = null;
        fetchInFlight = false;
        resetElectionTimeout();
        notifyLeaderChangeIfNeeded();
    }

    private void becomeCandidate() {
        state = RaftState.CANDIDATE;
        currentEpoch++;
        votedFor = null;
        currentLeader = null;
        fetchInFlight = false;
        resetElectionTimeout();
        notifyLeaderChangeIfNeeded();
    }

    private void becomeLeader() {
        state = RaftState.LEADER;
        currentLeader = id;
        fetchInFlight = false;

        for (ProcessId v : voterIds) {
            matchIndex.put(v, 0);
        }

        notifyLeaderChangeIfNeeded();

        // Raft §8 no-op entry in current epoch so prior-epoch entries can commit
        appendLogEntry(new MetadataRecord.NoOpRecord());

        electionTimeout.stop();
        ticksSinceBeginEpoch = 0;
        broadcastBeginQuorumEpoch();
    }

    // endregion

    // region Log Append, Commit & Listener Delivery

    private int appendLogEntry(MetadataRecord record) {
        int newIndex = log.size();
        LogEntry entry = new LogEntry(newIndex, currentEpoch, record);
        log.add(entry);
        persistEntry(entry);
        updateCommitIndex();
        return newIndex;
    }

    private void updateCommitIndex() {
        if (state != RaftState.LEADER) {
            return;
        }
        for (int index = commitIndex + 1; index < log.size(); index++) {
            LogEntry entry = log.get(index);
            if (entry.term() != currentEpoch) {
                continue;
            }
            if (replicationCountFor(index) >= getMajority()) {
                commitIndex = index;
                applyCommittedEntries();
            }
        }
    }

    private int replicationCountFor(int index) {
        int count = 1; // leader has already flushed this entry synchronously
        for (ProcessId v : voterIds) {
            if (!v.equals(id) && matchIndex.getOrDefault(v, 0) >= index) {
                count++;
            }
        }
        return count;
    }

    private void applyCommittedEntries() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = log.get(lastApplied);
            lastAppliedEpoch = entry.term();
            notifyCommit(lastApplied, entry.term(), entry.record());
        }
    }

    private void notifyCommit(int offset, int epoch, MetadataRecord record) {
        for (RaftClientListener listener : listeners) {
            listener.handleCommit(offset, epoch, record);
        }
    }

    private void notifyLeaderChangeIfNeeded() {
        LeaderAndEpoch current = new LeaderAndEpoch(currentLeader, currentEpoch);
        if (!current.equals(lastNotifiedLeader)) {
            lastNotifiedLeader = current;
            for (RaftClientListener listener : listeners) {
                listener.handleLeaderChange(current);
            }
        }
    }

    // endregion

    // region Helpers & Inspection

    private int getLastLogIndex() {
        return log.size() - 1;
    }

    private int getLastLogEpoch() {
        return log.get(log.size() - 1).term();
    }

    private int getMajority() {
        return (voterIds.size() / 2) + 1;
    }

    private void resetElectionTimeout() {
        electionTimeout = newElectionTimeout();
        electionTimeout.start();
    }

    private Timeout newElectionTimeout() {
        return new Timeout(id + "-election-timeout", electionTimeoutTicks + electionJitter.nextInt(electionTimeoutTicks));
    }

    private void closeMetadataLogQuietly() {
        if (metadataLog != null) {
            try {
                metadataLog.close();
            } catch (IOException ignored) {
            }
            metadataLog = null;
        }
    }

    @Override
    public void close() {
        closeMetadataLogQuietly();
    }

    public LeaderAndEpoch leaderAndEpoch() {
        return new LeaderAndEpoch(currentLeader, currentEpoch);
    }

    public boolean isLeader() {
        return voter && state == RaftState.LEADER;
    }

    public RaftState raftState() {
        return state;
    }

    public int currentEpoch() {
        return currentEpoch;
    }

    public ProcessId currentLeader() {
        return currentLeader;
    }

    public int commitIndex() {
        return commitIndex;
    }

    public int lastApplied() {
        return lastApplied;
    }

    public int logSize() {
        return log.size();
    }

    public LogEntry logEntry(int index) {
        return index < log.size() ? log.get(index) : null;
    }

    // endregion
}
