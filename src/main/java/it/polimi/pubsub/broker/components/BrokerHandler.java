package it.polimi.pubsub.broker.components;

import it.polimi.pubsub.broker.Broker;
import it.polimi.pubsub.messages.Message;
import it.polimi.pubsub.messages.MessageType;
import it.polimi.pubsub.messages.brokerMessages.BrokerHelloMessage;
import it.polimi.pubsub.messages.brokerMessages.RedirectToLeaderMessage;
import it.polimi.pubsub.network.TcpConnection;

import java.util.concurrent.ExecutorService;

public class BrokerHandler extends ConnectionHandler {

    // Information about other Brokers

    private String remoteHost;
    private int remoteBrokerPort;
    private volatile boolean clusterMember = false;
    // Raft cluster of the remote broker
    private volatile String remoteClusterId;

    public BrokerHandler(TcpConnection connection, Broker broker, ExecutorService executor) {
        super(connection, broker, executor);
    }

    protected void registerNode(String brokerId) {
        broker.addPeerToRegistry(brokerId, this);
    }

    protected void nodeDisconnection(String brokerId) {
        broker.onBrokerDisconnection(brokerId);
    }

    public boolean performHandshake(String selfId, int selfBrokerPort, String selfClusterId) throws Exception {
        // 1. Announce ourselves synchronously — before the write loop exists
        connection.send(new BrokerHelloMessage(selfId, 0, System.currentTimeMillis(), selfBrokerPort, selfClusterId));

        // 2. Block until we read their identity
        Message hello = connection.receive();
        if (hello != null && hello.getType() == MessageType.LEADER_LOOKUP) {
            RedirectToLeaderMessage redirect = broker.knownLeaderRedirect();
            if (redirect != null) {
                connection.send(redirect);
            }
            connection.close();
            return false;
        }
        if (hello == null || hello.getType() != MessageType.BROKER_HELLO) {
            connection.close();
            throw new Exception("Handshake failed: expected BROKER_HELLO, got "
                    + (hello == null ? "null" : hello.getType()));
        }

        // 3. nodeId is now known before any loop starts
        this.nodeId = hello.getSenderId();

        // Legge host/port dalla connessione TCP sottostante + cluster ID
        this.remoteHost = connection.getRemoteHost();
        this.remoteBrokerPort = ((BrokerHelloMessage) hello).getBrokerPort();
        this.remoteClusterId = ((BrokerHelloMessage) hello).getClusterId();
        return true;
    }

    public String getRemoteHost() {
        return remoteHost;
    }

    public int getRemoteBrokerPort() {
        return remoteBrokerPort;
    }

    public void markAsClusterMember() {
        this.clusterMember = true;
    }

    public boolean isClusterMember() {
        return clusterMember;
    }

    public String getRemoteClusterId() {
        return remoteClusterId;
    }

    // Only overwrite with a known id: client-style heartbeats and SOLO brokers send null.
    public void updateRemoteClusterId(String clusterId) {
        if (clusterId != null) {
            this.remoteClusterId = clusterId;
        }
    }

    public boolean isBridgeTo(String localClusterId) {
        return remoteClusterId != null && localClusterId != null && !remoteClusterId.equals(localClusterId);
    }

    public BrokerAddress getAddress() {
        return new BrokerAddress(nodeId, remoteHost, remoteBrokerPort);
    }

}
