package it.polimi.pubsub.messages;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import it.polimi.pubsub.messages.brokerMessages.*;

@JsonTypeInfo(
        use = JsonTypeInfo.Id.NAME,
        include = JsonTypeInfo.As.PROPERTY,
        property = "type",
        visible = false  // don't inject "type" into the deserialized object
)

@JsonSubTypes({
        @JsonSubTypes.Type(value = PublishMessage.class, name = "PUBLISH"),
        @JsonSubTypes.Type(value = BrokerPublishMessage.class, name = "BROKER_PUBLISH"),
        @JsonSubTypes.Type(value = SubscribeMessage.class, name = "SUBSCRIBE"),
        @JsonSubTypes.Type(value = BrokerSubscribeMessage.class, name = "BROKER_SUBSCRIBE"),
        @JsonSubTypes.Type(value = UnsubscribeMessage.class, name = "UNSUBSCRIBE"),
        @JsonSubTypes.Type(value = BrokerUnsubscribeMessage.class, name = "BROKER_UNSUBSCRIBE"),
        @JsonSubTypes.Type(value = BrokerHelloMessage.class, name = "BROKER_HELLO"),
        @JsonSubTypes.Type(value = HeartbeatMessage.class, name = "HEARTBEAT"),
        @JsonSubTypes.Type(value = AckMessage.class, name = "ACK"),
        @JsonSubTypes.Type(value = JoinClusterMessage.class,    name = "JOIN_CLUSTER"),
        @JsonSubTypes.Type(value = JoinClusterAckMessage.class, name = "JOIN_CLUSTER_ACK"),
        @JsonSubTypes.Type(value = RedirectToLeaderMessage.class, name = "REDIRECT_TO_LEADER"),
        @JsonSubTypes.Type(value = AppendEntryMessage.class, name = "APPEND_ENTRY"),
        @JsonSubTypes.Type(value = AppendEntryAckMessage.class, name = "APPEND_ENTRY_ACK"),
        @JsonSubTypes.Type(value = CommitEntryMessage.class, name = "COMMIT_ENTRY"),
        @JsonSubTypes.Type(value = RequestVoteMessage.class, name = "REQUEST_VOTE"),
        @JsonSubTypes.Type(value = RequestVoteAckMessage.class, name = "REQUEST_VOTE_ACK"),
        @JsonSubTypes.Type(value = PendingDeliveryMessage.class, name = "SNAPSHOT_PENDING_DELIVERY"),
        @JsonSubTypes.Type(value = InstallSnapshotMessage.class, name = "INSTALL_SNAPSHOT"),
        @JsonSubTypes.Type(value = InstallSnapshotAckMessage.class, name = "INSTALL_SNAPSHOT_ACK"),
        @JsonSubTypes.Type(value = LeaderLookupMessage.class, name = "LEADER_LOOKUP"),
        @JsonSubTypes.Type(value = BridgeInfoMessage.class, name = "BRIDGE_INFO")
})

public abstract class Message {

    private final String senderId;
    private final long sequenceNumber;
    private final long timestamp;

    protected Message(String senderId, long sequenceNumber, long timestamp) {
        this.sequenceNumber = sequenceNumber;
        this.senderId = senderId;
        this.timestamp = timestamp;
    }

    public abstract MessageType getType();

    public String getSenderId() {
        return senderId;
    }

    public long getSequenceNumber() { return sequenceNumber; }

    public long getTimestamp() {
        return timestamp;
    }

    @JsonIgnore
    public String getMessageId() {
        // Added timestamp so that if client reboot and counter starts from 0, there is no collision.
        return senderId + ":" + sequenceNumber + ":" + timestamp;
    }
}
