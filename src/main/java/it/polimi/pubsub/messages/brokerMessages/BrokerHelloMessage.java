package it.polimi.pubsub.messages.brokerMessages;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import it.polimi.pubsub.messages.Message;
import it.polimi.pubsub.messages.MessageType;

public class BrokerHelloMessage extends Message {

    private final int brokerPort;

    // Raft cluster of the sender, null if it is SOLO
    private final String clusterId;

    public BrokerHelloMessage(
            @JsonProperty("senderId") String senderId,
            @JsonProperty("sequenceNumber") long sequenceNumber,
            @JsonProperty("timestamp") long timestamp,
            @JsonProperty("brokerPort") int brokerPort,
            @JsonProperty("clusterId") String clusterId) {

        super(senderId, sequenceNumber, timestamp);
        this.brokerPort = brokerPort;
        this.clusterId = clusterId;
    }

    @JsonProperty("brokerPort")
    public int getBrokerPort() { return brokerPort; }

    @JsonProperty("clusterId")
    public String getClusterId() { return clusterId; }

    @Override
    @JsonIgnore
    public MessageType getType() {
        return MessageType.BROKER_HELLO;
    }


}