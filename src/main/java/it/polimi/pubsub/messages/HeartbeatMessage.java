package it.polimi.pubsub.messages;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import it.polimi.pubsub.broker.components.BrokerAddress;

import java.util.List;

public class HeartbeatMessage extends Message {

    private final int term;
    private final String leaderId;

    // leaderHeartbeat = true only if sent by real leader.
    private final boolean leaderHeartbeat;
    // valid only if leaderHeartbeat = true
    private final int leaderClientPort;

    // Sender's Raft cluster (null for clients and SOLO brokers) and its known members.
    // A bridged leader in another cluster uses the members list to find the new leader after a failover.
    private final String clusterId;
    private final List<BrokerAddress> clusterMembers;

    @JsonCreator
    public HeartbeatMessage(
            @JsonProperty("senderId") String senderId,
            @JsonProperty("sequenceNumber") long sequenceNumber,
            @JsonProperty("timestamp") long timestamp,
            @JsonProperty("term") int term,
            @JsonProperty("leaderId") String leaderId,
            @JsonProperty("leaderHeartbeat") boolean leaderHeartbeat,
            @JsonProperty("leaderClientPort") int leaderClientPort,
            @JsonProperty("clusterId") String clusterId,
            @JsonProperty("clusterMembers") List<BrokerAddress> clusterMembers) {

        super(senderId, sequenceNumber, timestamp);
        this.term = term;
        this.leaderId = leaderId;
        this.leaderHeartbeat = leaderHeartbeat;
        this.leaderClientPort = leaderClientPort;
        this.clusterId = clusterId;
        this.clusterMembers = clusterMembers == null ? List.of() : clusterMembers;
    }

    public String getClusterId() { return clusterId; }

    public List<BrokerAddress> getClusterMembers() { return clusterMembers; }

    public int getTerm() {
        return term;
    }

    public String getLeaderId() {
        return leaderId;
    }

    public boolean isLeaderHeartbeat() { return leaderHeartbeat; }

    public int getLeaderClientPort() { return leaderClientPort; }

    @Override
    @JsonIgnore
    public MessageType getType() {
        return MessageType.HEARTBEAT;
    }
}
