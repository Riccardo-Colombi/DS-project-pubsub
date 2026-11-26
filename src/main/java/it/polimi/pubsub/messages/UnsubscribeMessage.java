package it.polimi.pubsub.messages;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public class UnsubscribeMessage extends Message {

    public static final long GRACE_WINDOW_MS = 30000;   // 30 seconds
    public static final long CLOCK_SKEW_MS = 500;       // 0.5 seconds

    private final String topic;


    // The grace rule: a publish created before the unsubscribe is still delivered if it arrives within the grace window.
    // The delay maybe was caused by infrastructure problems
    public static boolean deliverableAfterUnsubscribe(long publishTimestamp, long unsubscribeTimestamp, long now) {
        return !graceExpired(unsubscribeTimestamp, now) && publishTimestamp < unsubscribeTimestamp - CLOCK_SKEW_MS;
    }

    public static boolean graceExpired(long unsubscribeTimestamp, long now) {
        return now - unsubscribeTimestamp > GRACE_WINDOW_MS;
    }

    @JsonCreator
    public UnsubscribeMessage(
            @JsonProperty("senderId") String senderId,
            @JsonProperty("sequenceNumber") long sequenceNumber,
            @JsonProperty("timestamp") long timestamp,
            @JsonProperty("topic") String topic) {

        super(senderId, sequenceNumber, timestamp);
        this.topic = topic;
    }

    public String getTopic() { return topic; }

    @Override
    @JsonIgnore
    public MessageType getType() {
        return MessageType.UNSUBSCRIBE;
    }
}
