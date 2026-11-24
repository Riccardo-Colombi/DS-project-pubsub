package it.polimi.pubsub;

import it.polimi.pubsub.broker.Broker;
import it.polimi.pubsub.broker.components.BrokerRole;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Leader a1 (cluster A) is bridged to leader b1 (cluster B). b1 crashes, B elects a new leader,
 * and a1 must find it (LEADER_LOOKUP) and bridge to it, while staying leader of its own cluster
 * even though B's term is now higher than A's.
 */
public class BridgeFailoverIntegrationTest {

    private static final String ROOT = "data/bridgeTest";

    private Broker a1, b1, b2, b3;

    @BeforeEach
    public void setUp() throws IOException {
        cleanDataDirectory(ROOT);
        // Leaders advertise a resolved LAN IP by default: keep everything on loopback for the test
        System.setProperty("broker.advertisedHost", "127.0.0.1");
    }

    @AfterEach
    public void tearDown() throws IOException {
        for (Broker b : new Broker[]{a1, b1, b2, b3}) {
            if (b != null) b.crash();
        }
        System.clearProperty("broker.advertisedHost");
        try {
            cleanDataDirectory(ROOT);
        } catch (IOException e) {
            // crash() leaves the WAL writer open and Windows refuses to delete open files; setUp cleans next run
        }
    }

    @Test
    public void testBridgedLeaderReconnectsToNewLeaderAfterFailover() throws Exception {
        a1 = new Broker("a1", 7190, 7180, ROOT + "/wal_a1.log", ROOT + "/off_a1");
        b1 = new Broker("b1", 7191, 7181, ROOT + "/wal_b1.log", ROOT + "/off_b1");
        b2 = new Broker("b2", 7192, 7182, ROOT + "/wal_b2.log", ROOT + "/off_b2");
        b3 = new Broker("b3", 7193, 7183, ROOT + "/wal_b3.log", ROOT + "/off_b3");
        for (Broker b : List.of(a1, b1, b2, b3)) b.run();
        Thread.sleep(500);

        a1.createCluster();
        b1.createCluster();
        Thread.sleep(300);
        b2.joinCluster("localhost", 7191);
        b3.joinCluster("localhost", 7191);
        Thread.sleep(1000);

        a1.connectToPeer("localhost", 7191); // the bridge
        // Let at least one heartbeat carry cluster B's member list to a1
        Thread.sleep(4000);

        b1.crash();

        // Election 6-12s (sometimes more than one round) + reconnect retries every 2s
        assertTrue(waitFor(60_000, () ->
                        (b2.getRole() == BrokerRole.LEADER && a1.isConnectedToBroker("b2"))
                     || (b3.getRole() == BrokerRole.LEADER && a1.isConnectedToBroker("b3"))),
                "a1 should be bridged to cluster B's new leader");

        assertEquals(BrokerRole.LEADER, a1.getRole(), "Cluster B's higher term must not make a1 step down");
        assertEquals(1, a1.getCurrentTerm(), "a1 must not have taken cluster B's term");
    }

    private static boolean waitFor(long timeoutMs, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return true;
            Thread.sleep(250);
        }
        return condition.getAsBoolean();
    }

    private void cleanDataDirectory(String dirPath) throws IOException {
        Path root = Paths.get(dirPath);
        if (!Files.exists(root)) return;
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }
            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                if (exc != null) throw exc;
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
