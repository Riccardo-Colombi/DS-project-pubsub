package it.polimi.pubsub.broker.components;

import it.polimi.pubsub.broker.Broker;
import it.polimi.pubsub.messages.brokerMessages.BrokerHelloMessage;
import it.polimi.pubsub.messages.brokerMessages.LeaderLookupMessage;
import it.polimi.pubsub.messages.brokerMessages.RedirectToLeaderMessage;
import it.polimi.pubsub.network.TcpConnection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class BrokerHandlerTest {

    @Mock private TcpConnection connection;
    @Mock private Broker broker;
    @Mock private ExecutorService executor;

    private BrokerHandler handler;

    @BeforeEach
    public void setUp() {
        handler = new BrokerHandler(connection, broker, executor);
    }

    @Test
    public void testHandshakeRecordsRemoteClusterAndDetectsBridge() throws Exception {
        when(connection.receive()).thenReturn(new BrokerHelloMessage("b1", 0, 0, 9090, "cluster-B"));
        when(connection.getRemoteHost()).thenReturn("10.0.0.2");

        assertTrue(handler.performHandshake("a1", 8090, "cluster-A"));

        assertEquals("cluster-B", handler.getRemoteClusterId());
        assertTrue(handler.isBridgeTo("cluster-A"));
        assertFalse(handler.isBridgeTo("cluster-B"), "same cluster is a peer, not a bridge");
        assertFalse(handler.isBridgeTo(null), "a SOLO broker has no bridges");
    }

    @Test
    public void testSoloPeerIsNotABridge() throws Exception {
        when(connection.receive()).thenReturn(new BrokerHelloMessage("joiner", 0, 0, 9090, null));

        handler.performHandshake("leader", 8090, "cluster-A");

        assertFalse(handler.isBridgeTo("cluster-A"), "a SOLO broker joining us must not be treated as a bridge");
        handler.updateRemoteClusterId(null);
        assertNull(handler.getRemoteClusterId(), "null from a heartbeat must not overwrite");
    }

    @Test
    public void testLeaderLookupIsAnsweredAndNotRegistered() throws Exception {
        RedirectToLeaderMessage redirect = new RedirectToLeaderMessage("b3", 1, 0, "b2", "10.0.0.2", 9091, 8081);
        when(connection.receive()).thenReturn(new LeaderLookupMessage("a1", 1, 0));
        when(broker.knownLeaderRedirect()).thenReturn(redirect);

        assertFalse(handler.performHandshake("b3", 9092, "cluster-B"));

        verify(connection).send(redirect);
        verify(connection).close();
        verify(broker, never()).addPeerToRegistry(any(), any());
    }

    @Test
    public void testLeaderLookupWithoutKnownLeaderClosesSilently() throws Exception {
        when(connection.receive()).thenReturn(new LeaderLookupMessage("a1", 1, 0));
        when(broker.knownLeaderRedirect()).thenReturn(null);

        assertFalse(handler.performHandshake("b3", 9092, "cluster-B"));

        verify(connection, never()).send(isA(RedirectToLeaderMessage.class));
        verify(connection).close();
    }
}
