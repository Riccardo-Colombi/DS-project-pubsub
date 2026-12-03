package it.polimi.pubsub.broker;

import it.polimi.pubsub.broker.components.BrokerHandler;
import it.polimi.pubsub.broker.components.*;
import it.polimi.pubsub.broker.raft.Raft;
import it.polimi.pubsub.broker.storage.RaftMetadata;
import it.polimi.pubsub.broker.storage.WriteAheadLog;
import it.polimi.pubsub.messages.*;
import it.polimi.pubsub.messages.brokerMessages.*;
import it.polimi.pubsub.network.TcpConnection;
import it.polimi.pubsub.broker.states.*;
import it.polimi.pubsub.utils.ConsoleAppender;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import static it.polimi.pubsub.broker.components.BrokerRole.*;

// State machine for roles LEADER, FOLLOWER, CANDIDATE
// Add random timout for leader election

public class Broker {

    private final String BROKER_ID;

    private final TopicSubscribersTable topicSubscribersTable;
    private final ConnectionRegistry connectionRegistry;
    private final AckTracker ackTracker;
    private final WriteAheadLog wal;
    private final OfflineMessageStore offlineStore;

    Cache<String, Boolean> messageCache = Caffeine.newBuilder()
            .maximumSize(10000)
            .expireAfterWrite(CACHE_LIFETIME, TimeUnit.MINUTES)
            .build();

    // Crash simulation
    private volatile boolean crashed = false;
    private volatile ServerSocket clientServerSocket;
    private volatile ServerSocket brokerServerSocket;

    private final ExecutorService executor;
    private final ScheduledExecutorService scheduler;
    private AtomicLong brokerCounter;

    private final int CLIENT_PORT;
    private final int BROKER_PORT;

    private static final long ACK_TIMEOUT_MS                = 5000;
    private static final long RETRY_INTERVAL_MS             = 2000;
    private static final long HEARTBEAT_TIMEOUT_MS          = 25000;
    private static final long HEARTBEAT_CHECK_INTERVAL_MS   = 3000;
    private static final long HEARTBEAT_INTERVAL_MS         = 3000;
    private static final long CACHE_LIFETIME                = 2;
    private static final long CONNECT_TIMEOUT_MS            = 2000;
    private static final int  BRIDGE_FAST_ATTEMPTS          = 30;
    private static final long BRIDGE_SLOW_RETRY_MS          = 30000;

    // Messages that needs to not be sent to other clusters
    private static final Set<MessageType> CLUSTER_ONLY_TYPES = EnumSet.of(
            MessageType.APPEND_ENTRY, MessageType.APPEND_ENTRY_ACK, MessageType.COMMIT_ENTRY,
            MessageType.REQUEST_VOTE, MessageType.REQUEST_VOTE_ACK,
            MessageType.INSTALL_SNAPSHOT, MessageType.INSTALL_SNAPSHOT_ACK);

    // Other cluster information
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, BrokerAddress>> bridgedClusterMembers = new ConcurrentHashMap<>();
    private final Set<String> bridgeReconnectsInProgress = ConcurrentHashMap.newKeySet();

    // Added in case of high traffic scenario (in this project is not needed, but hypothetically is good)
    private final AtomicInteger messagesSinceLastCheck = new AtomicInteger(0);
    private static final int SIZE_CHECK_INTERVAL            = 50;

    private static final long SNAPSHOT_SIZE_THRESHOLD_BYTES = 5 * 1024 * 1024; // 5MB

    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();

    private final Raft raftEngine;
    private final PubSubRouter pubSubRouter;
    private final List<BrokerAddress> restoredPeers;

    public Broker(String brokerId, int brokerPort, int clientPort,
                  String walFilePath, String offlineStorePath) throws Exception {
        BROKER_ID        = brokerId;
        this.CLIENT_PORT = clientPort;
        this.BROKER_PORT = brokerPort;

        this.topicSubscribersTable = new TopicSubscribersTable();
        this.connectionRegistry    = new ConnectionRegistry();
        this.ackTracker            = new AckTracker();
        this.wal                   = new WriteAheadLog(walFilePath);
        this.offlineStore          = new OfflineMessageStore(offlineStorePath);
        this.executor              = Executors.newCachedThreadPool();
        this.scheduler             = Executors.newScheduledThreadPool(2);
        this.brokerCounter         = new AtomicLong(0);

        this.raftEngine   = new Raft(BROKER_ID, BROKER_PORT, CLIENT_PORT, this, connectionRegistry);
        this.pubSubRouter = new PubSubRouter(BROKER_ID, this, topicSubscribersTable, offlineStore, connectionRegistry, ackTracker);

        offlineStore.recover();

        RaftMetadata savedRaftState = wal.readRaftMetadata();
        if (savedRaftState != null) {
            raftEngine.restoreState(savedRaftState);
            this.restoredPeers = savedRaftState.getKnownPeers();
        } else {
            this.restoredPeers = Collections.emptyList();
        }

        recoverState();
    }

    public void run() {
        try {
            startHeartbeat();
            startHeartbeatChecker();
            startRetryScheduler();
            startElectionTimeoutChecker();
            executor.submit(this::runClientListener);
            executor.submit(this::runBrokerListener);

            attemptClusterRejoin();
        } catch (Exception e) {
            ConsoleAppender.asyncMessage(String.format("[Broker] [ERROR] Run error: %s", e.getMessage()));
        }
    }

    private void runClientListener() {
        try (ServerSocket ss = new ServerSocket(CLIENT_PORT)) {
            this.clientServerSocket = ss;
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Listening for clients on port %d",
                    BROKER_ID, CLIENT_PORT));

            while (!crashed) {
                Socket socket = ss.accept();
                TcpConnection conn = new TcpConnection(socket);

                ClientHandler handler = new ClientHandler(conn, this, executor);
                handler.start();
            }
        } catch (Exception e) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] TcpServer error: %s",
                    BROKER_ID, e.getMessage()));
        }
    }

    private void runBrokerListener() {
        try (ServerSocket ss = new ServerSocket(BROKER_PORT)) {
            this.brokerServerSocket = ss;
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Listening for brokers on port %d",
                    BROKER_ID, BROKER_PORT));

            while (!crashed) {
                Socket socket = ss.accept();
                socket.setSoTimeout(5000); // handshake must complete within 5s

                TcpConnection conn = new TcpConnection(socket);
                BrokerHandler handler = new BrokerHandler(conn, this, executor);

                try {
                    if (!handler.performHandshake(BROKER_ID, BROKER_PORT, raftEngine.getClusterId())) {
                        continue;
                    }
                    if (handler.isBridgeTo(raftEngine.getClusterId()) && raftEngine.getRole() != LEADER) {
                        redirectBridgeToLeader(handler, conn);
                        continue;
                    }
                    socket.setSoTimeout(0);
                    addPeerToRegistry(handler.getNodeId(), handler);
                    handler.start();
                    pubSubRouter.shareTopicSubscribers(handler);

                    ConsoleAppender.asyncMessage(String.format("[Broker %s] Connected to peer: %s",
                            BROKER_ID, handler.getNodeId()));
                } catch (Exception e) {
                    ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Handshake failed, rejecting connection: %s",
                            BROKER_ID, e.getMessage()));
                    conn.close(); // don't let a bad peer into the system
                }
            }
        } catch (Exception e) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] TcpServer error: %s",
                    BROKER_ID, e.getMessage()));
        }
    }

    /**
     * Bridges are leader-to-leader: a non-leader that receives one from another cluster answers with
     * REDIRECT_TO_LEADER and closes, without registering the dialer or exchanging subscriptions.
     * The dialing leader then moves to our leader in handleRedirectToLeader().
     * With no live leader known (election running) it just closes, and the dialer's re-dial loop retries.
     */
    private void redirectBridgeToLeader(BrokerHandler handler, TcpConnection conn) throws Exception {
        RedirectToLeaderMessage redirect = raftEngine.knownLeaderRedirect();
        if (redirect == null) {
            conn.close();
        } else {
            conn.send(redirect);
            // Don't close right away: the dialer is still writing its subscriptions to us, and a reset socket
            // could kill its reader before it processes the redirect. It disconnects itself once redirected.
            scheduler.schedule(() -> {
                try { conn.close(); } catch (IOException ignored) { }
            }, ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }

        ConsoleAppender.asyncMessage(String.format("[Broker %s] Bridge from %s (cluster %s) refused: not the leader, redirected to %s",
                BROKER_ID, handler.getNodeId(), handler.getRemoteClusterId(),
                redirect != null ? redirect.getLeaderId() : "nobody (no leader known)"));
    }

    private void attemptClusterRejoin() {
        if (restoredPeers == null || restoredPeers.isEmpty()) return;

        executor.submit(() -> {
            for (BrokerAddress peer : restoredPeers) {
                try {
                    ConsoleAppender.asyncMessage(String.format("[Broker %s] Trying to re-enter in the cluster with the help of peer %s",
                            BROKER_ID, peer.getBrokerId()));
                    joinCluster(peer.getHost(), peer.getBrokerPort());
                    return; // Sent request without exception of connection. Not "I'm in the cluster."
                } catch (Exception e) {
                    ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Peer %s not reachable (%s), trying the next one.",
                            BROKER_ID, peer.getBrokerId(), e.getMessage()));
                }
            }
            ConsoleAppender.asyncMessage(String.format("[Broker %s] No known peer reachable. Broker alone 'till external join",
                    BROKER_ID));
        });
    }

    public BrokerHandler connectToPeer(String brokerHost, int brokerPort) throws Exception {
        Socket socket = new Socket();
        // Bounded connect: dead or partitioned peer must not block the caller for the OS default
        socket.connect(new InetSocketAddress(brokerHost, brokerPort), (int) CONNECT_TIMEOUT_MS);
        socket.setSoTimeout(5000);

        TcpConnection conn = new TcpConnection(socket);
        BrokerHandler handler = new BrokerHandler(conn, this, executor);

        if (!handler.performHandshake(BROKER_ID, BROKER_PORT, raftEngine.getClusterId())) {
            throw new Exception("Handshake failed: peer sent LEADER_LOOKUP instead of BROKER_HELLO");
        }
        socket.setSoTimeout(0);
        addPeerToRegistry(handler.getNodeId(), handler);
        handler.start();
        pubSubRouter.shareTopicSubscribers(handler);

        ConsoleAppender.asyncMessage(String.format("[Broker %s] Connected to peer: %s", BROKER_ID, handler.getNodeId()));
        return handler;
    }

    private void recoverState() throws Exception {
        List<Message> messages = wal.recover();

        for (Message msg : messages) {
            switch (msg.getType()) {
                case SUBSCRIBE:
                    SubscribeMessage sub = (SubscribeMessage) msg;
                    topicSubscribersTable.clearUnsubscribe(sub.getTopic(), sub.getSenderId());
                    // Preserve the durable flag stored in the snapshot
                    topicSubscribersTable.addClientSubscription(sub.getTopic(), sub.getSenderId(), sub.isDurable());

                    // Populate the connection registry with recovered durable clients.
                    if (sub.isDurable()) {
                        connectionRegistry.markClientOffline(sub.getSenderId());
                    }
                    break;

                case UNSUBSCRIBE:
                    pubSubRouter.applyToLocalState(msg); // also restores the grace record
                    break;

                case PUBLISH:
                    PublishMessage pub = (PublishMessage) msg;
                    Set<String> subscribersAtThatTime = topicSubscribersTable.getInterestedClients(pub.getTopic());
                    if (!subscribersAtThatTime.isEmpty()) {
                        ackTracker.trackDelivery(pub, subscribersAtThatTime);
                    }
                    break;

                case SNAPSHOT_PENDING_DELIVERY:
                    PendingDeliveryMessage pdm = (PendingDeliveryMessage) msg;
                    if (!pdm.getPendingSubscribers().isEmpty()) {
                        ackTracker.trackDelivery(pdm.getOriginalMessage(), pdm.getPendingSubscribers());
                    }
                    break;

                case ACK:
                    AckMessage ack = (AckMessage) msg;
                    ackTracker.handleAck(ack.getAcknowledgedMessageId(), ack.getSenderId());
                    break;

                case BROKER_SUBSCRIBE:
                    BrokerSubscribeMessage bSub = (BrokerSubscribeMessage) msg;
                    topicSubscribersTable.addBrokerSubscription(bSub.getTopic(), bSub.getInterestedBrokerId(), bSub.getSenderId());
                    break;

                case BROKER_UNSUBSCRIBE:
                    BrokerUnsubscribeMessage bUnsub = (BrokerUnsubscribeMessage) msg;
                    topicSubscribersTable.removeBrokerSubscription(bUnsub.getTopic(), bUnsub.getInterestedBrokerId());
                    break;

                case BROKER_PUBLISH:
                    BrokerPublishMessage bPub = (BrokerPublishMessage) msg;
                    Set<String> interestedClientsAtThatTime = topicSubscribersTable.getInterestedClients(bPub.getTopic());
                    if (!interestedClientsAtThatTime.isEmpty()) {
                        ackTracker.trackDelivery(bPub.getOriginalMessage(), interestedClientsAtThatTime);
                    }
                    break;

                case BRIDGE_INFO:
                    applyBridgeInfo((BridgeInfoMessage) msg);
                    break;

                default:
                    // This is for HEARTBEAT
                    break;
            }
        }

        ConsoleAppender.asyncMessage(String.format("[Broker %s] State recovered from WAL (%d entries).",
                BROKER_ID, messages.size()));
    }

    public void onMessageReceived(Message message) throws Exception {
        if (crashed) return;

        stateLock.writeLock().lock();
        try {
            if (handleBridgeTraffic(message)) {
                return;
            }

            if (message.getType() != MessageType.HEARTBEAT
                    && message.getType() != MessageType.APPEND_ENTRY
                    && message.getType() != MessageType.APPEND_ENTRY_ACK
                    && message.getType() != MessageType.COMMIT_ENTRY
                    && message.getType() != MessageType.REQUEST_VOTE
                    && message.getType() != MessageType.REQUEST_VOTE_ACK) {

                wal.append(message);

                // Filtering the ACK out because they are not that relevant
                if (message.getType() != MessageType.ACK && (message.getType() != MessageType.BROKER_SUBSCRIBE && this.getRole() == FOLLOWER)) {
                    ConsoleAppender.asyncMessage(String.format("[Broker %s] Received %s (msgId: %s)",
                            BROKER_ID, message.getType(), message.getSequenceNumber()));
                }
            }

            raftEngine.getState().onMessageReceived(message);
        } finally {
            stateLock.writeLock().unlock();
        }

        // Counter for extra "optimization"
        if (messagesSinceLastCheck.incrementAndGet() >= SIZE_CHECK_INTERVAL) {
            messagesSinceLastCheck.set(0);

            // Trigger size-based: check the dimension of the file on disk
            if (wal.getSize() >= SNAPSHOT_SIZE_THRESHOLD_BYTES) {
                takeSnapshot();
            }
        }
    }

    // Keeps two bridged Raft clusters independent
    private boolean handleBridgeTraffic(Message message) {
        BrokerHandler peer = connectionRegistry.getBrokerHandler(message.getSenderId());
        if (peer == null) {
            return false; // there is no link with us
        }

        if (message.getType() == MessageType.HEARTBEAT) {
            peer.updateRemoteClusterId(((HeartbeatMessage) message).getClusterId());
        }

        if (!peer.isBridgeTo(raftEngine.getClusterId())) {
            return false;
        }

        if (message.getType() == MessageType.HEARTBEAT) {
            peer.updateHeartbeat();
            rememberBridgedClusterMembers(peer, (HeartbeatMessage) message);
            return true;
        }

        if (CLUSTER_ONLY_TYPES.contains(message.getType())) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Dropped %s from bridged broker %s (cluster %s)",
                    BROKER_ID, message.getType(), peer.getNodeId(), peer.getRemoteClusterId()));
            return true;
        }

        return false;
    }

    private void rememberBridgedClusterMembers(BrokerHandler bridge, HeartbeatMessage hb) {
        List<BrokerAddress> seen = new ArrayList<>(hb.getClusterMembers());
        seen.add(bridge.getAddress());

        if (mergeBridgeMembers(bridge.getRemoteClusterId(), seen)) {
            replicateBridgeInfo(bridge.getRemoteClusterId());
        }
    }

    /**
     * Merge, never replace: a new elected remote leader may not have marked every member yet.
     * @return true if a member was added or its address changed (i.e. worth replicating)
     */
    private boolean mergeBridgeMembers(String clusterId, Collection<BrokerAddress> members) {
        if (clusterId == null) return false;

        Map<String, BrokerAddress> known = bridgedClusterMembers.computeIfAbsent(clusterId, id -> new ConcurrentHashMap<>());
        boolean changed = false;
        for (BrokerAddress member : members) {
            if (member == null || member.getBrokerId() == null || member.getHost() == null) continue;

            BrokerAddress previous = known.put(member.getBrokerId(), member);
            if (previous == null || !member.getHost().equals(previous.getHost())
                    || member.getBrokerPort() != previous.getBrokerPort()) {
                changed = true;
            }
        }
        return changed;
    }

    private void applyBridgeInfo(BridgeInfoMessage info) {
        mergeBridgeMembers(info.getBridgedClusterId(), info.getMembers());
    }

    /**
     * Leader only: put what we know about a bridged cluster in our Raft log, so that a future leader of
     * our cluster (or this broker after a restart, via the WAL) can re-dial it.
     */
    private void replicateBridgeInfo(String clusterId) {
        stateLock.writeLock().lock();
        try {
            Map<String, BrokerAddress> members = bridgedClusterMembers.get(clusterId);
            if (crashed || raftEngine.getRole() != LEADER || members == null) return;

            BridgeInfoMessage info = new BridgeInfoMessage(BROKER_ID, getMessageCounter(), System.currentTimeMillis(),
                    clusterId, List.copyOf(members.values()));
            wal.append(info);
            replicateToFollowers(info);
        } catch (Exception e) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Failed to replicate bridge info for cluster %s: %s",
                    BROKER_ID, clusterId, e.getMessage()));
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    public void dispatchMessage(Message message) throws Exception {
        switch (message.getType()) {
            case SUBSCRIBE:
                pubSubRouter.handleSubscribe((SubscribeMessage) message);
                break;
            case BROKER_SUBSCRIBE:
                pubSubRouter.handleBrokerSubscribe((BrokerSubscribeMessage) message);
                break;
            case UNSUBSCRIBE:
                pubSubRouter.handleUnsubscribe((UnsubscribeMessage) message);
                break;
            case BROKER_UNSUBSCRIBE:
                pubSubRouter.handleBrokerUnsubscribe((BrokerUnsubscribeMessage) message);
                break;
            case PUBLISH:
                pubSubRouter.handlePublish((PublishMessage) message);
                break;
            case BROKER_PUBLISH:
                pubSubRouter.handleBrokerPublish((BrokerPublishMessage) message);
                break;
            case ACK:
                handleAcknowledgement((AckMessage) message);
                break;
            case HEARTBEAT:
                updateHeartbeat(message.getSenderId());
                break;
            case JOIN_CLUSTER:
                raftEngine.getState().onMessageReceived(message);
                break;
            case JOIN_CLUSTER_ACK:
                raftEngine.handleJoinClusterAck((JoinClusterAckMessage) message);
                break;
            case REDIRECT_TO_LEADER:
                handleRedirectToLeader((RedirectToLeaderMessage) message);
                break;
            case APPEND_ENTRY_ACK:
                raftEngine.handleAppendEntryAck((AppendEntryAckMessage) message);
                break;
            case COMMIT_ENTRY:
                raftEngine.commitEntry(((CommitEntryMessage) message).getLogIndex());
                break;
            case REQUEST_VOTE:
                raftEngine.handleRequestVote((RequestVoteMessage) message);
                break;
            case REQUEST_VOTE_ACK:
                raftEngine.handleRequestVoteAck((RequestVoteAckMessage) message);
                break;
            case INSTALL_SNAPSHOT:
                raftEngine.handleInstallSnapshot((InstallSnapshotMessage) message);
                break;
            case INSTALL_SNAPSHOT_ACK:
                raftEngine.handleInstallSnapshotAck((InstallSnapshotAckMessage) message);
                break;
            case BRIDGE_INFO:
                // Leader applying its own committed entry: the info is already in memory, merge is a no-op
                applyBridgeInfo((BridgeInfoMessage) message);
                break;

            default:
                ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Unknown message type received.",
                        BROKER_ID));
        }
    }

    void handleAcknowledgement(AckMessage msg) {
        String senderId = msg.getSenderId();
        updateHeartbeat(senderId);

        ackTracker.handleAck(msg.getAcknowledgedMessageId(), senderId);
    }

    public void updateHeartbeat(String senderId) {

        // System.out.println(this.BROKER_ID + " received heartbeat from " + senderId);

        ConnectionHandler handler = connectionRegistry.getConnectionHandler(senderId);

        // Redirect only if the role is FOLLOWER. A SOLO broker should never redirect
        if (connectionRegistry.isKnownClient(senderId) && raftEngine.getRole() == BrokerRole.FOLLOWER) {
            redirectClientToLeader(senderId);
        }

        if (handler != null) {
            handler.updateHeartbeat();
        }
    }

    // ------------------------------------------------------------------
    // Heartbeat
    // ------------------------------------------------------------------

    private void startHeartbeat() {
        scheduler.scheduleAtFixedRate(this::sendHeartbeat, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void sendHeartbeat() {
        if (crashed) return;

        boolean isLeader = raftEngine.getRole() == LEADER;
        String clusterId = raftEngine.getClusterId();
        List<BrokerAddress> clusterMembers = connectionRegistry.getClusterMembers().stream()
                .map(BrokerHandler::getAddress)
                .toList();
        HeartbeatMessage hm = new HeartbeatMessage(BROKER_ID, 0, System.currentTimeMillis(),
                raftEngine.getCurrentTerm(), getCurrentLeaderId(), isLeader, isLeader ? CLIENT_PORT : -1,
                clusterId, clusterMembers);

        for (BrokerHandler handler : connectionRegistry.getConnectedBrokerHandlers()) {
            handler.send(hm);
            handler.updateHeartbeat();

            if (isLeader && !handler.isBridgeTo(clusterId)) {
                raftEngine.sendAppendEntriesToFollower(handler.getNodeId());
            }
        }
    }

    /*
    private void sendHeartbeat() {
        HeartbeatMessage hm = new HeartbeatMessage(BROKER_ID, 0, System.currentTimeMillis());

        for (BrokerHandler handler : connectionRegistry.getConnectedBrokerHandlers()) {
            handler.send(hm);
        }
    }
    */

    // ------------------------------------------------------------------
    // Heartbeat checker
    // ------------------------------------------------------------------

    private void startHeartbeatChecker() {
        scheduler.scheduleAtFixedRate(this::checkHeartbeats, 0, HEARTBEAT_CHECK_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void checkHeartbeats() {
        for (ConnectionHandler handler : connectionRegistry.getConnectedHandlers()) {
            if (handler.isTimedOut(HEARTBEAT_TIMEOUT_MS)) {
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Node %s timed out, disconnecting.", BROKER_ID, handler.getNodeId()));
                handler.forceDisconnect();
            }
        }
    }

    private void startElectionTimeoutChecker() {
        scheduler.scheduleAtFixedRate(this::checkElectionTimeout, raftEngine.getElectionTimeoutMs(), 10, TimeUnit.MILLISECONDS);
    }

    private void checkElectionTimeout() {
        raftEngine.checkElectionTimeout();
    }

    public void updateLeaderHeartbeat() {
        raftEngine.updateLeaderHeartbeat();
    }

    public synchronized void startElection() {
        raftEngine.startElection();
    }

    public synchronized void handleRequestVote(RequestVoteMessage msg) {
        raftEngine.handleRequestVote(msg);
    }

    public synchronized void handleRequestVoteAck(RequestVoteAckMessage msg) {
        raftEngine.handleRequestVoteAck(msg);
    }

    public synchronized void becomeFollower(int term, String leaderId) {
        raftEngine.becomeFollower(term, leaderId);
    }

    public synchronized void replicateToFollowers(Message msg) throws Exception {
        raftEngine.replicateToFollowers(msg);
    }

    public synchronized void sendAppendEntriesToFollower(String followerId) {
        raftEngine.sendAppendEntriesToFollower(followerId);
    }

    public synchronized void handleAppendEntry(AppendEntryMessage msg) throws Exception {
        raftEngine.handleAppendEntry(msg);
    }

    public synchronized void handleAppendEntryAck(AppendEntryAckMessage msg) throws Exception {
        raftEngine.handleAppendEntryAck(msg);
    }

    public synchronized void commitEntry(int logIndex) {
        raftEngine.commitEntry(logIndex);
    }

    public void applyToLocalState(Message message) {
        if (message.getType() == MessageType.BRIDGE_INFO) {
            applyBridgeInfo((BridgeInfoMessage) message);
            return;
        }
        pubSubRouter.applyToLocalState(message);
    }

    // ------------------------------------------------------------------
    // Retry scheduler
    // ------------------------------------------------------------------

    private void startRetryScheduler() {
        scheduler.scheduleAtFixedRate(this::retryExpiredMessages, 0, RETRY_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void retryExpiredMessages() {
        List<PendingMessage> expiredMessages = ackTracker.getExpiredMessages(ACK_TIMEOUT_MS);

        // resend unacked messages to brokers and clients
        for (PendingMessage pending : expiredMessages) {
            // Skip messages already fully acknowledged
            if (pending.isFullyAcknowledged()) continue;

            pending.resetTimestamp(); // update message sent time

            for (String subscriberId : pending.getPendingSubscribers()) {
                ConnectionHandler handler = connectionRegistry.getConnectionHandler(subscriberId);
                if (handler != null) {
                    handler.send(pending.getMessage());
                    // If offline, the OfflineMessageStore already holds the message;
                    // deliverOfflineMessages() will push it on reconnect.
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // Message helpers
    // ------------------------------------------------------------------

    public long getMessageCounter() {
        return brokerCounter.incrementAndGet();
    }

    /** Runs a routing task later, under the state lock, only if this broker still routes (leader or solo) and is up. */
    public void runLaterAsLeader(Runnable task, long delayMs) {
        scheduler.schedule(() -> {
            stateLock.writeLock().lock();
            try {
                BrokerRole role = raftEngine.getRole();
                if (!crashed && (role == LEADER || role == BrokerRole.SOLO)) task.run();
            } catch (Exception e) {
                ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Delayed task failed: %s", BROKER_ID, e.getMessage()));
            } finally {
                stateLock.writeLock().unlock();
            }
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------
    // ACK helpers
    // ------------------------------------------------------------------

    public void sendAck(String nodeId, String msgId) {
        ConnectionHandler handler = connectionRegistry.getConnectionHandler(nodeId);

        if (handler != null) {
            Message ack = generateAck(msgId);
            handler.send(ack);
        }
    }

    AckMessage generateAck(String msgId) {
        long brokerSeqNum = getMessageCounter();
        long currentTime = System.currentTimeMillis();
        return new AckMessage(BROKER_ID, brokerSeqNum, currentTime, msgId);
    }

    // ------------------------------------------------------------------
    // Client lifecycle
    // ------------------------------------------------------------------

    public void redirectClientToLeader(String clientId) {
        if (raftEngine.getLeaderHost() == null || raftEngine.getLeaderClientPort() <= 0) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Cannot redirect client %s — leader address unknown", BROKER_ID, clientId));
            return;
        }

        long seq = getMessageCounter();
        RedirectToLeaderMessage redirect = new RedirectToLeaderMessage(
                BROKER_ID, seq, System.currentTimeMillis(),
                raftEngine.getCurrentLeaderId(), raftEngine.getLeaderHost(), raftEngine.getLeaderPort(), raftEngine.getLeaderClientPort());

        ConnectionHandler handler = connectionRegistry.getConnectionHandler(clientId);

        if (handler != null) {
            handler.send(redirect);
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Redirecting client/broker %s to leader at %s:%d",
                    BROKER_ID, clientId, raftEngine.getLeaderHost(), raftEngine.getLeaderClientPort()));
        }
    }

    /**
     * Called by ClientHandler when a client connects (first time or reconnect).
     * On reconnect: updates the handler and delivers any buffered offline messages.
     */
    public void addClientToRegistry(String clientId, ClientHandler handler) {
        stateLock.readLock().lock();
        try {
            boolean isReconnect = connectionRegistry.isKnownClient(clientId);
            connectionRegistry.registerClient(clientId, handler); // always replaces stale handler

            if (raftEngine.getRole() == BrokerRole.FOLLOWER) {
                redirectClientToLeader(clientId);
                return;
            }

            if (isReconnect) {
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Client %s reconnected. Delivering offline messages...", BROKER_ID, clientId));
                pubSubRouter.deliverOfflineMessages(clientId);
            } else {
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Client %s connected (new session).", BROKER_ID, clientId));
            }
        } finally {
            stateLock.readLock().unlock();
        }
    }

    public String getBrokerId() {
        return BROKER_ID;
    }

    /**
     * Drain the OfflineMessageStore for this client and push all buffered
     * messages down the freshly re-established connection.
     * Also resets AckTracker timestamps to prevent immediate double-delivery
     * from the retry scheduler.
     */
    private void deliverOfflineMessages(String clientId) {
        try {
            List<PublishMessage> backlog = offlineStore.drain(clientId);
            if (backlog.isEmpty()) return;

            ConsoleAppender.asyncMessage(String.format("[Broker %s] [OfflineStore] Delivering %d buffered messages to %s",
                    BROKER_ID, backlog.size(), clientId));

            ClientHandler handler = connectionRegistry.getClientHandler(clientId);
            if (handler == null) return; // client disconnected again immediately

            for (PublishMessage msg : backlog)
                handler.send(msg);

            // Reset retry timers so the scheduler doesn't re-send before the client ACKs
            ackTracker.resetTimestampsForSubscriber(clientId);

        } catch (Exception e) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Error delivering offline messages to %s: %s",
                    BROKER_ID, clientId, e.getMessage()));
        }
    }

    public void addPeerToRegistry(String brokerId, BrokerHandler handler) {
        connectionRegistry.registerBroker(brokerId, handler);

        // New bridge: record it in our Raft log right away, without waiting for the first heartbeat
        if (handler.isBridgeTo(raftEngine.getClusterId())
                && mergeBridgeMembers(handler.getRemoteClusterId(), List.of(handler.getAddress()))) {
            replicateBridgeInfo(handler.getRemoteClusterId());
        }
    }

    /**
     * Called by ClientHandler on TCP disconnection.
     * Marks the client offline (keeps the record for durable subscriptions)
     * and removes only non-durable subscriptions.
     */
    public void onClientDisconnection(String clientId) {
        getStateLock().readLock().lock();
        try{
            // keep record, drop handler
            connectionRegistry.markClientOffline(clientId);
            pubSubRouter.onClientDisconnection(clientId);

            boolean hasDurable = false;
            for (String topic : topicSubscribersTable.getTopics()) {
                if (topicSubscribersTable.getInterestedClients(topic).contains(clientId) &&
                        topicSubscribersTable.isDurableSubscriber(clientId, topic)) {
                    hasDurable = true;
                    break;
                }
            }

            if (!hasDurable) {
                ackTracker.removeOfflineClientReferences(clientId);
            }

            if (raftEngine.getRole() == BrokerRole.LEADER) {
                long currentTime = System.currentTimeMillis();

                for (String topic : topicSubscribersTable.getTopics()) {
                    if (topicSubscribersTable.getInterestedClients(topic).contains(clientId)) {

                        if (!topicSubscribersTable.isDurableSubscriber(clientId, topic)) {
                            long seq = getMessageCounter();
                            UnsubscribeMessage unsubMsg = new UnsubscribeMessage(clientId, seq, currentTime, topic);

                            try {
                                dispatchMessage(unsubMsg);
                            } catch (Exception e) {
                                ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Failed to clean up subscription for %s: %s",
                                        BROKER_ID, clientId, e.getMessage()));
                            }
                        }
                    }
                }
            }
        } finally {
            stateLock.readLock().unlock();
        }
    }

    private ReentrantReadWriteLock getStateLock() {
        return stateLock;
    }

    public void onBrokerDisconnection(String brokerId) {
        getStateLock().readLock().lock();
        try {
            BrokerHandler lost = connectionRegistry.getBrokerHandler(brokerId);
            String lostBridgeClusterId = (lost != null && lost.isBridgeTo(raftEngine.getClusterId()))
                    ? lost.getRemoteClusterId() : null;

            if (connectionRegistry.isBrokerConnected(brokerId)) {
                connectionRegistry.disconnectBroker(brokerId);

                // Remove all subscription from broker disconnected
                for (String topic : topicSubscribersTable.getTopics()) {
                    if (topicSubscribersTable.getInterestedBrokersInfo(topic).containsKey(brokerId)) {

                        boolean removed = topicSubscribersTable.removeBrokerSubscription(topic, brokerId);

                        // Forward the cancel of the subscription to other brokers if necessary
                        if (removed && raftEngine.getRole() == BrokerRole.LEADER) {
                            long seq = getMessageCounter();
                            long currentTime = System.currentTimeMillis();
                            BrokerUnsubscribeMessage bUnsub = new BrokerUnsubscribeMessage(
                                    BROKER_ID, seq, currentTime, brokerId, topic);
                            try {
                                dispatchMessage(bUnsub);
                            } catch (Exception e) {
                                ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Failed to clean up broker subscription for %s: %s",
                                        BROKER_ID, brokerId, e.getMessage()));
                            }
                        }
                    }
                }
            }

            // Skip if another link to that cluster is up, e.g. we were just redirected from its follower to its leader
            if (lostBridgeClusterId != null && !hasBridgeTo(lostBridgeClusterId)) {
                // Retry on the lost broker
                bridgedClusterMembers.computeIfAbsent(lostBridgeClusterId, id -> new ConcurrentHashMap<>())
                        .putIfAbsent(brokerId, lost.getAddress());
                scheduleBridgeReconnect(lostBridgeClusterId);
            }
        } finally {
            stateLock.readLock().unlock();
        }
    }

    // ------------------------------------------------------------------
    //                      Bridge reconnection
    // ------------------------------------------------------------------

    private boolean hasBridgeTo(String clusterId) {
        return connectionRegistry.getConnectedBrokerHandlers().stream()
                .anyMatch(h -> clusterId.equals(h.getRemoteClusterId()));
    }

    /**
     * Called by Raft when this broker becomes leader (election or createCluster).
     * Bridges belong to the cluster, not to one broker: re-dial every bridged cluster we know of
     * (replicated BRIDGE_INFO entries, or recovered from the WAL) that we are not linked to.
     */
    public void onBecameLeader() {
        for (String clusterId : bridgedClusterMembers.keySet()) {
            if (!hasBridgeTo(clusterId)) {
                scheduleBridgeReconnect(clusterId);
            }
        }
    }

    /**
     * Exactly one side of a bridge re-dials it: the cluster with the lower id. Otherwise, when a leader
     * changes, both its successor and the surviving remote leader would dial at once and create two links
     * for the same broker id, which the registry cannot hold (the old one's disconnect removes the new one).
     */
    private boolean shouldDialBridgeTo(String remoteClusterId) {
        String localClusterId = raftEngine.getClusterId();
        return localClusterId != null && localClusterId.compareTo(remoteClusterId) < 0;
    }

    /**
     * Bridge to another cluster dropped (leader crashed or network partition) or we just became leader.
     * Ask the members we know who their leader is (LEADER_LOOKUP), then bridge to it.
     * Fast retries cover an election in the other cluster; after that it keeps retrying slowly forever,
     * so a cluster that is down for a long time is re-bridged when it comes back.
     * Runs on the executor: connects can block, and the scheduler threads drive heartbeats/elections.
     */
    private void scheduleBridgeReconnect(String clusterId) {
        if (crashed) {
            return; // our own crash() is what dropped the bridge
        }
        if (!shouldDialBridgeTo(clusterId)) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Bridge to cluster %s down: waiting for it to re-dial (lower cluster id dials)",
                    BROKER_ID, clusterId));
            return;
        }

        if (!bridgeReconnectsInProgress.add(clusterId)) {
            return; // it is already running
        }

        executor.submit(() -> {
            try {
                for (int attempt = 1; ; attempt++) {
                    Thread.sleep(attempt <= BRIDGE_FAST_ATTEMPTS ? RETRY_INTERVAL_MS : BRIDGE_SLOW_RETRY_MS);

                    // Leadership moved: the new leader of our cluster takes over in onBecameLeader()
                    if (crashed || raftEngine.getRole() != LEADER || hasBridgeTo(clusterId)) {
                        return;
                    }

                    if (tryReconnectBridge(clusterId)) {
                        return;
                    }

                    if (attempt == BRIDGE_FAST_ATTEMPTS) {
                        ConsoleAppender.asyncMessage(String.format("[Broker %s] Bridge to cluster %s: no leader after %d attempts, retrying every %ds",
                                BROKER_ID, clusterId, BRIDGE_FAST_ATTEMPTS, BRIDGE_SLOW_RETRY_MS / 1000));
                    } else {
                        ConsoleAppender.asyncMessage(String.format("[Broker %s] Bridge to cluster %s: leader not found yet (attempt %d)",
                                BROKER_ID, clusterId, attempt));
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                bridgeReconnectsInProgress.remove(clusterId);
            }
        });
    }

    private boolean tryReconnectBridge(String clusterId) {
        Map<String, BrokerAddress> members = bridgedClusterMembers.getOrDefault(clusterId, new ConcurrentHashMap<>());

        for (BrokerAddress member : members.values()) {
            RedirectToLeaderMessage leader = lookupLeader(member, clusterId);
            if (leader == null) {
                continue; // unreachable, wrong cluster, or still electing
            }

            // ask for next member
            try {
                BrokerHandler handler = connectToPeer(leader.getLeaderHost(), leader.getLeaderPort());
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Bridge to cluster %s re-established with new leader %s",
                        BROKER_ID, clusterId, handler.getNodeId()));
                return true;
            } catch (Exception e) {
                // The answer may still name the dead leader (election not over yet)
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Leader %s of cluster %s not reachable at %s:%d (%s)",
                        BROKER_ID, leader.getLeaderId(), clusterId, leader.getLeaderHost(), leader.getLeaderPort(), e.getMessage()));
                return false;
            }
        }
        return false;
    }

    /**
     * One-shot query on a throw-away socket: read the member's BROKER_HELLO, send LEADER_LOOKUP instead of
     * our own hello, read the REDIRECT_TO_LEADER. The member never registers us, so no subscriptions are
     * exchanged with a follower that would drop them.
     */
    private RedirectToLeaderMessage lookupLeader(BrokerAddress member, String expectedClusterId) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(member.getHost(), member.getBrokerPort()), (int) CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(5000);
            TcpConnection conn = new TcpConnection(socket);

            Message hello = conn.receive();
            if (!(hello instanceof BrokerHelloMessage memberHello) || !expectedClusterId.equals(memberHello.getClusterId())) {
                return null; // that address now belongs to someone else
            }

            conn.send(new LeaderLookupMessage(BROKER_ID, getMessageCounter(), System.currentTimeMillis()));
            Message reply = conn.receive(); // null = member closed without an answer (no live leader known)
            return reply instanceof RedirectToLeaderMessage redirect ? redirect : null;
        } catch (Exception e) {
            return null;
        }
    }

    public RedirectToLeaderMessage knownLeaderRedirect() {
        return raftEngine.knownLeaderRedirect();
    }

    // ------------------------------------------------------------------
    // Snapshot
    // ------------------------------------------------------------------

    public List<Message> gatherStateForSnapshot() {
        List<Message> snapshotState = new java.util.ArrayList<>();
        long currentTime = System.currentTimeMillis();

        // 1. Saves subscriptions
        for (String topic : topicSubscribersTable.getTopics()) {
            for (Map.Entry<String, String> entry : topicSubscribersTable.getInterestedBrokersInfo(topic).entrySet()) {
                snapshotState.add(new BrokerSubscribeMessage(entry.getValue(), 0, currentTime, entry.getKey(), topic));
            }
            for (String clientId : topicSubscribersTable.getInterestedClients(topic)) {
                boolean durable = topicSubscribersTable.isDurableSubscriber(clientId, topic);
                snapshotState.add(new SubscribeMessage(clientId, 0, currentTime, topic, durable));
            }
        }

        // 2. Saves pending messages
        for (PendingMessage pending : ackTracker.getPendingMessages()) {
            snapshotState.add(new PendingDeliveryMessage(
                    BROKER_ID, 0, currentTime,
                    pending.getMessage(),
                    new java.util.HashSet<>(pending.getPendingSubscribers())
            ));
        }

        // 3. Saves bridged clusters, so compaction does not lose them
        bridgedClusterMembers.forEach((clusterId, members) ->
                snapshotState.add(new BridgeInfoMessage(BROKER_ID, 0, currentTime, clusterId, List.copyOf(members.values()))));

        return snapshotState;
    }

    private void takeSnapshot() throws Exception {
        stateLock.writeLock().lock();
        try {
            // Check is some other threads already did the snapshot.
            // The check is done by analyzing if the file is small enough.
            if (wal.getSize() < SNAPSHOT_SIZE_THRESHOLD_BYTES) {
                return;
            }

            List<Message> snapshotState = gatherStateForSnapshot();

            wal.snapshot(snapshotState);

            List<BrokerAddress> clusterPeers = connectionRegistry.getClusterMembers().stream()
                    .map(h -> new BrokerAddress(h.getNodeId(), h.getRemoteHost(), h.getRemoteBrokerPort()))
                    .toList();
            // Use of getClusterMembers() [filtered on isClusterMember() == true] because it saves only members o the
            // cluster raft instead of broker connections that are generic/volatile.

            RaftMetadata raftMetadata = new RaftMetadata(
                    raftEngine.getCurrentTerm(),
                    raftEngine.getVotedFor(),
                    raftEngine.getCommitIndex(),
                    raftEngine.getLastApplied(),
                    raftEngine.getClusterId(),
                    clusterPeers);
            wal.writeRaftMetadata(raftMetadata);

            // Empty the RAM memory or the ArrayList explodes.
            raftEngine.clearLogInMemory();
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    // Called by Raft when a Distributed Snapshot arrives from the Leader
    public void installStateFromSnapshot(List<Message> snapshotState) throws Exception {
        stateLock.writeLock().lock();
        try {
            topicSubscribersTable.clear();
            ackTracker.clear();

            // Rebuild memory using the Leader's snapshot
            for (Message msg : snapshotState) {
                if (msg.getType() == MessageType.SUBSCRIBE) {
                    SubscribeMessage sub = (SubscribeMessage) msg;
                    topicSubscribersTable.addClientSubscription(sub.getTopic(), sub.getSenderId(), sub.isDurable());
                    if (sub.isDurable()) {
                        connectionRegistry.markClientOffline(sub.getSenderId());
                    }
                } else if (msg.getType() == MessageType.BROKER_SUBSCRIBE) {
                    BrokerSubscribeMessage bSub = (BrokerSubscribeMessage) msg;
                    topicSubscribersTable.addBrokerSubscription(bSub.getTopic(), bSub.getInterestedBrokerId(), bSub.getSenderId());
                } else if (msg.getType() == MessageType.SNAPSHOT_PENDING_DELIVERY) {
                    PendingDeliveryMessage pdm = (PendingDeliveryMessage) msg;
                    if (!pdm.getPendingSubscribers().isEmpty()) {
                        ackTracker.trackDelivery(pdm.getOriginalMessage(), pdm.getPendingSubscribers());
                    }
                } else if (msg.getType() == MessageType.BRIDGE_INFO) {
                    applyBridgeInfo((BridgeInfoMessage) msg);
                }
            }

            // Atomically replace the local WAL file with the new snapshot and update RaftMetadata
            wal.snapshot(snapshotState);

            List<BrokerAddress> clusterPeers = connectionRegistry.getClusterMembers().stream()
                    .map(h -> new BrokerAddress(h.getNodeId(), h.getRemoteHost(), h.getRemoteBrokerPort()))
                    .toList();

            RaftMetadata raftMetadata = new RaftMetadata(
                    raftEngine.getCurrentTerm(),
                    raftEngine.getVotedFor(),
                    raftEngine.getCommitIndex(),
                    raftEngine.getLastApplied(),
                    raftEngine.getClusterId(),
                    clusterPeers);
            wal.writeRaftMetadata(raftMetadata);

            messagesSinceLastCheck.set(0);

            ConsoleAppender.asyncMessage(String.format("[Broker %s] Successfully installed distributed snapshot and synced with Leader.",
                    BROKER_ID));
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    // ------------------------------------------------------------------
    // Cluster lifecycle
    // ------------------------------------------------------------------

    public void createCluster() {
        raftEngine.createCluster();
    }

    public void joinCluster(String host, int port) throws Exception {
        if (raftEngine.getRole() != BrokerRole.SOLO) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] joinCluster() called on a broker that is not SOLO (current role: %s)",
                    BROKER_ID, raftEngine.getRole()));
            return;
        }

        BrokerHandler handler = connectToPeer(host, port);

        long seq = getMessageCounter();
        JoinClusterMessage joinMsg = new JoinClusterMessage(BROKER_ID, seq, System.currentTimeMillis());
        handler.send(joinMsg);
    }

    public void handleJoinClusterRequest(JoinClusterMessage msg) {
        raftEngine.handleJoinClusterRequest(msg);
    }

    private void handleRedirectToLeader(RedirectToLeaderMessage msg) throws Exception {
        if (BROKER_ID.equals(msg.getLeaderId())) {
            return;
        }

        ConsoleAppender.asyncMessage(String.format("[Broker %s] Redirected to leader at %s:%d",
                BROKER_ID, msg.getLeaderHost(), msg.getLeaderPort()));

        if (raftEngine.getRole() == LEADER){
            try{
                // Updating routing table.
                // It's the first step, otherwise the new leader would see the old leader as still interested to some topics
                pubSubRouter.handleLeaderModification(msg.getSenderId(), msg.getLeaderId());

                // Creating connection to new leader of the cluster
                connectToPeer(msg.getLeaderHost(), msg.getLeaderPort());

                // Deleting connection to old leader of the cluster
                BrokerHandler handler = this.connectionRegistry.getBrokerHandler(msg.getSenderId());
                if (handler != null) {
                    handler.forceDisconnect();
                }

            } catch (Exception e){
                ConsoleAppender.asyncMessage(String.format("[Broker %s] Error while redirecting to leader at %s:%d",
                        BROKER_ID, msg.getLeaderHost(), msg.getLeaderPort()));
            }
        } else
            joinCluster(msg.getLeaderHost(), msg.getLeaderPort());
    }

    public void appendToWal(Message msg) throws Exception {
        wal.append(msg);
    }

    public ExecutorService getExecutor() {
        return executor;
    }

    //----------------------------------------------------------
    // TEST FUNCTIONS
    //----------------------------------------------------------

    public int getCurrentTerm() {
        return raftEngine.getCurrentTerm();
    }

    public synchronized int getLastLogIndex() {
        return raftEngine.getLastLogIndex();
    }

    public synchronized int getLastLogTerm() {
        return raftEngine.getLastLogTerm();
    }

    public BrokerRole getRole() {
        return raftEngine.getRole();
    }

    public int getCommitIndex() {
        return raftEngine.getCommitIndex();
    }

    public int getLastApplied() {
        return raftEngine.getLastApplied();
    }

    public String getClusterId() {
        return raftEngine.getClusterId();
    }

    public boolean isConnectedToBroker(String brokerId) {
        return connectionRegistry.isBrokerConnected(brokerId);
    }

    public boolean isSubscribed(String clientId, String topic) {
        return topicSubscribersTable.getInterestedClients(topic).contains(clientId);
    }

    public synchronized void crash() {
        if (crashed) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Already crashed — ignoring duplicate crash().",
                    BROKER_ID));
            return;
        }

        ConsoleAppender.asyncMessage(String.format("[Broker %s] CRASH simulated. Node is now offline (term=%d, role=%s).",
                BROKER_ID, raftEngine.getCurrentTerm(), raftEngine.getRole()));

        crashed = true;
        raftEngine.setState(new SoloState(this));
        new ArrayList<>(connectionRegistry.getConnectedBrokerHandlers())
                .forEach(h -> h.forceDisconnect());
        try {
            if (clientServerSocket != null) clientServerSocket.close();
        } catch (IOException e) {

        }
        try {
            if (brokerServerSocket != null)
                brokerServerSocket.close();
        }
        catch (IOException e) {

        }
        try {
            wal.close();
        } catch (IOException e) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] [ERROR] Failed to close the WAL: %s", BROKER_ID, e.getMessage()));
        }
    }

    public void resurrect(String peerHost, int peerBrokerPort) throws Exception {
        if (!crashed) {
            ConsoleAppender.asyncMessage(String.format("[Broker %s] Not crashed — ignoring resurrect().", BROKER_ID));
            return;
        }

        ConsoleAppender.asyncMessage(String.format("[Broker %s] RESURRECTING. Coming back online...", BROKER_ID));

        wal.reopen();
        crashed = false;
        raftEngine.reset();
        executor.submit(this::runClientListener);
        executor.submit(this::runBrokerListener);

        Thread.sleep(500);

        joinCluster(peerHost, peerBrokerPort);
        ConsoleAppender.asyncMessage(String.format("[Broker %s] Sent join request — waiting for cluster acceptance...",
                BROKER_ID));
    }

    public void updateLeaderClientPort(int port) {
        raftEngine.setLeaderClientPort(port);
    }

    public String getCurrentLeaderId() {
        return raftEngine.getCurrentLeaderId();
    }
}