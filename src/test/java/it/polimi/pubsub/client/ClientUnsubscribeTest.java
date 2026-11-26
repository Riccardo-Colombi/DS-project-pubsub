package it.polimi.pubsub.client;

import it.polimi.pubsub.messages.Message;
import it.polimi.pubsub.messages.SubscribeMessage;
import it.polimi.pubsub.messages.UnsubscribeMessage;
import it.polimi.pubsub.network.MessageSerializer;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class ClientUnsubscribeTest {

    @Test
    public void testClientSendsUnsubscribeMessage() throws Exception {
        CountDownLatch messageReceived = new CountDownLatch(1);
        MessageSerializer serializer = new MessageSerializer();
        final String[] receivedJson = new String[1];

        Thread serverThread = new Thread(() -> {
            try (ServerSocket server = new ServerSocket(8087)) {
                Socket clientSocket = server.accept();
                BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));

                String line;
                while ((line = in.readLine()) != null) {
                    if (line.contains("UNSUBSCRIBE")) {
                        receivedJson[0] = line;
                        messageReceived.countDown();
                        break;
                    }
                }
            } catch (Exception ignored) {
            }
        });
        serverThread.start();
        Thread.sleep(500);

        Client client = new Client("test-client", "localhost", 8087);
        client.connect();
        client.unsubscribe("TestTopic");

        boolean success = messageReceived.await(5, TimeUnit.SECONDS);
        assertTrue(success, "Server should have received the unsubscribe message");

        UnsubscribeMessage msg = (UnsubscribeMessage) serializer.deserialize(receivedJson[0]);
        assertEquals("TestTopic", msg.getTopic());

        client.disconnect();
        serverThread.interrupt();
    }

    @Test
    public void testPublishAfterUnsubscribeIsIgnoredButOlderOneIsShown() {
        Client client = new Client("test-client", "localhost", 8079); // never connected
        long publishedBefore = System.currentTimeMillis() - 2000;
        assertTrue(client.acceptsPublish("A", System.currentTimeMillis()),
                "a topic never unsubscribed is accepted (e.g. durable backlog after restart)");

        client.subscribe("A");
        client.unsubscribe("A");
        assertTrue(client.acceptsPublish("A", publishedBefore), "published before the unsubscribe: still shown");
        assertFalse(client.acceptsPublish("A", System.currentTimeMillis()), "published after (or within the clock margin): ignored");

        client.subscribe("A");
        assertTrue(client.acceptsPublish("A", System.currentTimeMillis()));
    }

    @Test
    public void testPendingSubscribeIsNotResentAfterUnsubscribe() throws Exception {
        MessageSerializer serializer = new MessageSerializer();
        List<Message> received = new CopyOnWriteArrayList<>();

        // Fake broker that never ACKs, so the client keeps retrying
        Thread serverThread = new Thread(() -> {
            try (ServerSocket server = new ServerSocket(8079)) {
                Socket clientSocket = server.accept();
                BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
                String line;
                while ((line = in.readLine()) != null) received.add(serializer.deserialize(line));
            } catch (Exception ignored) {
            }
        });
        serverThread.start();
        Thread.sleep(500);

        Client client = new Client("test-client", "localhost", 8079);
        client.connect();
        client.subscribe("T");
        client.unsubscribe("T");

        Thread.sleep(8000); // ACK timeout 5s + retry tick 2s

        long subscribes = received.stream().filter(m -> m instanceof SubscribeMessage).count();
        long unsubscribes = received.stream().filter(m -> m instanceof UnsubscribeMessage).count();
        assertEquals(1, subscribes, "the SUBSCRIBE replaced by the UNSUBSCRIBE must not be retried");
        assertTrue(unsubscribes >= 2, "the UNSUBSCRIBE is still retried until ACKed");

        client.disconnect();
        serverThread.interrupt();
    }
}