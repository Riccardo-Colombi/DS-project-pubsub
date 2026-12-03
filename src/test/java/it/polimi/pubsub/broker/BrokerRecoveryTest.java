package it.polimi.pubsub.broker;

import it.polimi.pubsub.broker.components.TopicSubscribersTable;
import it.polimi.pubsub.broker.storage.WriteAheadLog;
import it.polimi.pubsub.messages.SubscribeMessage;
import it.polimi.pubsub.messages.UnsubscribeMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class BrokerRecoveryTest {

    @TempDir
    Path dir;

    @Test
    public void testGraceRecordsAreRebuiltFromTheWal() throws Exception {
        long now = System.currentTimeMillis();
        String walPath = dir.resolve("wal.log").toString();

        WriteAheadLog wal = new WriteAheadLog(walPath);
        for (String client : new String[]{"left", "returned"}) {
            wal.append(new SubscribeMessage(client, 1, now - 5000, "sport", true));
            wal.append(new UnsubscribeMessage(client, 2, now, "sport"));
        }
        wal.append(new SubscribeMessage("returned", 3, now, "sport", true));
        wal.append(new UnsubscribeMessage("neverSubscribed", 1, now, "sport"));
        wal.close();

        Broker broker = new Broker("recovery", 9390, 9380, walPath, dir.resolve("offline").toString());
        try {
            Field field = Broker.class.getDeclaredField("topicSubscribersTable");
            field.setAccessible(true);
            TopicSubscribersTable table = (TopicSubscribersTable) field.get(broker);

            assertEquals(Set.of("left"), table.getClientsInGrace("sport", now - 2000));
            assertEquals(Set.of(), table.getClientsInGrace("sport", now));
            assertEquals(Set.of("returned"), table.getInterestedClients("sport"));
        } finally {
            broker.crash();
        }
    }
}
