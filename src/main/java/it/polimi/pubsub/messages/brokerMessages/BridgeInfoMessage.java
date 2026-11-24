package it.polimi.pubsub.messages.brokerMessages;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import it.polimi.pubsub.broker.components.BrokerAddress;
import it.polimi.pubsub.messages.Message;
import it.polimi.pubsub.messages.MessageType;

import java.util.List;

/**
 * Raft log entry (never sent on its own): "our cluster is bridged to cluster X, whose members are ...".
 * The leader replicates it so that whichever broker becomes leader next, or restarts from the WAL,
 * can re-dial the bridge.
 */
public class BridgeInfoMessage extends Message {

    private final String bridgedClusterId;
    private final List<BrokerAddress> members;

    @JsonCreator
    public BridgeInfoMessage(
            @JsonProperty("senderId") String senderId,
            @JsonProperty("sequenceNumber") long sequenceNumber,
            @JsonProperty("timestamp") long timestamp,
            @JsonProperty("bridgedClusterId") String bridgedClusterId,
            @JsonProperty("members") List<BrokerAddress> members) {
        super(senderId, sequenceNumber, timestamp);
        this.bridgedClusterId = bridgedClusterId;
        this.members = members == null ? List.of() : members;
    }

    public String getBridgedClusterId() {
        return bridgedClusterId;
    }

    public List<BrokerAddress> getMembers() {
        return members;
    }

    @Override
    @JsonIgnore
    public MessageType getType() {
        return MessageType.BRIDGE_INFO;
    }
}
