package it.polimi.pubsub;

import it.polimi.pubsub.broker.Broker;
import it.polimi.pubsub.broker.components.BrokerRole;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Two 3-broker clusters X and Y, bridged leader to leader. One leader crashes, its cluster elects a new
 * leader, and the bridge must come back to the new leader while the surviving leader stays leader of
 * its own cluster (even though the other cluster's term is now higher).
 *
 * Only the cluster with the lower id re-dials, so which code path runs depends on whose leader crashes:
 * - higher-id leader crashes: the surviving lower-id leader finds the new leader via LEADER_LOOKUP;
 * - lower-id leader crashes:  its new leader re-dials using the replicated BRIDGE_INFO entries.
 */
public class BridgeFailoverIntegrationTest {

    private static final String ROOT = "data/bridgeTest";

    private final List<Broker> all = new ArrayList<>();
    private List<Broker> clusterX, clusterY;
    // One folder per test: crashed brokers of a previous test in this JVM still hold their WAL files open
    private String dataDir;

    @BeforeEach
    public void setUp() throws Exception {
        cleanQuietly();
        dataDir = ROOT + "/" + System.nanoTime();
        // Leaders advertise a resolved LAN IP by default: keep everything on loopback for the test
        System.setProperty("broker.advertisedHost", "127.0.0.1");

        clusterX = startCluster("x", 7190, 7180);
        clusterY = startCluster("y", 7193, 7183);
    }

    private void bridgeLeaders() throws Exception {
        clusterX.get(0).connectToPeer("localhost", 7193); // the bridge x1 <-> y1
        // Let heartbeats carry each side's member list and the BRIDGE_INFO entries commit
        Thread.sleep(4000);
    }

    @AfterEach
    public void tearDown() {
        all.forEach(Broker::crash);
        System.clearProperty("broker.advertisedHost");
        cleanQuietly();
    }

    private void cleanQuietly() {
        try {
            cleanDataDirectory(ROOT);
        } catch (IOException e) {
            // crash() leaves the WAL writer open and Windows refuses to delete open files; a later run cleans up
        }
    }

    @Test
    public void testBridgeToFollowerIsRedirectedToLeader() throws Exception {
        Broker x1 = clusterX.get(0), y1 = clusterY.get(0), y2 = clusterY.get(1);

        x1.connectToPeer("localhost", 7194); // y2, a follower of Y

        assertTrue(waitFor(10_000, () -> x1.isConnectedToBroker("y1") && !x1.isConnectedToBroker("y2")),
                "x1 should end up bridged to Y's leader y1, not to the follower y2");
        assertFalse(y2.isConnectedToBroker("x1"), "the follower must not register the bridge");
        assertTrue(y1.isConnectedToBroker("x1"));
        assertEquals(BrokerRole.LEADER, x1.getRole());
        assertEquals(BrokerRole.FOLLOWER, y2.getRole());
    }

    @Test
    public void testSurvivorRedialsWhenHigherIdLeaderCrashes() throws Exception {
        bridgeLeaders();
        boolean xIsLower = clusterX.get(0).getClusterId().compareTo(clusterY.get(0).getClusterId()) < 0;
        assertBridgeRecovers(xIsLower ? clusterY : clusterX, xIsLower ? clusterX : clusterY);
    }

    @Test
    public void testNewLeaderRedialsWhenLowerIdLeaderCrashes() throws Exception {
        bridgeLeaders();
        boolean xIsLower = clusterX.get(0).getClusterId().compareTo(clusterY.get(0).getClusterId()) < 0;
        assertBridgeRecovers(xIsLower ? clusterX : clusterY, xIsLower ? clusterY : clusterX);
    }

    private void assertBridgeRecovers(List<Broker> crashing, List<Broker> surviving) throws InterruptedException {
        Broker survivor = surviving.get(0);
        crashing.get(0).crash();

        // Election 6-12s (sometimes more than one round) + re-dial retries every 2s
        assertTrue(waitFor(60_000, () -> newLeader(crashing)
                        .map(leader -> survivor.isConnectedToBroker(leader.getBrokerId()))
                        .orElse(false)),
                "the surviving leader should be bridged to the new leader of the other cluster");

        assertEquals(BrokerRole.LEADER, survivor.getRole(), "the other cluster's higher term must not make the survivor step down");
        assertEquals(1, survivor.getCurrentTerm(), "the survivor must not have taken the other cluster's term");
    }

    private static Optional<Broker> newLeader(List<Broker> cluster) {
        return cluster.subList(1, cluster.size()).stream().filter(b -> b.getRole() == BrokerRole.LEADER).findFirst();
    }

    private List<Broker> startCluster(String prefix, int firstBrokerPort, int firstClientPort) throws Exception {
        List<Broker> cluster = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String id = prefix + (i + 1);
            Broker b = new Broker(id, firstBrokerPort + i, firstClientPort + i, dataDir + "/wal_" + id + ".log", dataDir + "/off_" + id);
            b.run();
            cluster.add(b);
            all.add(b);
        }
        Thread.sleep(500);

        cluster.get(0).createCluster();
        Thread.sleep(300);
        cluster.get(1).joinCluster("localhost", firstBrokerPort);
        cluster.get(2).joinCluster("localhost", firstBrokerPort);
        Thread.sleep(1000);
        return cluster;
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
