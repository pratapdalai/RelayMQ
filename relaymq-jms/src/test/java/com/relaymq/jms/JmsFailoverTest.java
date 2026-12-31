package com.relaymq.jms;

import com.relaymq.client.BrokerException;
import com.relaymq.client.ClientConfig;
import com.relaymq.client.QueueDefinition;
import com.relaymq.client.RelayMqClient;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import com.relaymq.server.BrokerPair;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A JMS connection that was given both brokers of a pair, as they change places. */
@Timeout(90)
class JmsFailoverTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    private static RelayMqConnectionFactory factory(int first, int second) {
        return new RelayMqConnectionFactory("127.0.0.1", first)
                .withFailover("127.0.0.1", second)
                .withRequestTimeout(Duration.ofSeconds(20));
    }

    private static void define(BrokerPair brokers) {
        try (RelayMqClient admin = RelayMqClient.connect(
                ClientConfig.of("127.0.0.1", brokers.first.port, "admin"))) {
            admin.defineQueue(QueueDefinition.persistent(ORDERS));
        }
    }

    @Test
    @DisplayName("a producer and a consumer carry on with the broker that takes over")
    void carriesOnAfterTheLeaderDies() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory)) {
            define(brokers);
            // The follower first, so that the connection has to find the leader to begin with.
            try (Connection connection =
                         factory(brokers.second.port, brokers.first.port).createConnection()) {
                Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
                Queue orders = session.createQueue(ORDERS);
                MessageProducer producer = session.createProducer(orders);
                MessageConsumer consumer = session.createConsumer(orders);
                producer.send(session.createTextMessage("before"));

                brokers.loseTheFirst();
                sendUntilAccepted(session, producer, "after");

                connection.start();
                assertEquals("before", ((TextMessage) consumer.receive(20_000)).getText());
                assertEquals("after", ((TextMessage) consumer.receive(20_000)).getText());
                JmsTestBase.awaitTrue("both to be acknowledged",
                        () -> brokers.second.depth(ORDERS) == 0);
            }
        }
    }

    /** The first may go down the connection that has just gone, which is the application's to repeat. */
    private static void sendUntilAccepted(Session session, MessageProducer producer, String text)
            throws JMSException {
        for (int refused = 0; ; refused++) {
            try {
                producer.send(session.createTextMessage(text));
                return;
            } catch (JMSException e) {
                assertEquals(JmsSupport.CODE_CONNECTION_FAILED, e.getErrorCode());
                assertTrue(refused < 5, "still refused: " + e);
            }
        }
    }

    @Test
    @DisplayName("a refusal by a broker that stopped leading is the sender's, and what was open is lost")
    void movesWhenTheLeaderStandsDown() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory)) {
            define(brokers);
            try (Connection connection =
                         factory(brokers.first.port, brokers.second.port).createConnection()) {
                Session transacted = connection.createSession(Session.SESSION_TRANSACTED);
                transacted.createProducer(transacted.createQueue(ORDERS))
                        .send(transacted.createTextMessage("never committed"));
                Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
                MessageProducer producer = session.createProducer(session.createQueue(ORDERS));

                brokers.changePlaces();
                JMSException refused = assertThrows(JMSException.class,
                        () -> producer.send(session.createTextMessage("refused")));
                assertEquals(ErrorCode.NOT_LEADER, assertInstanceOf(BrokerException.class,
                        refused.getLinkedException()).errorCode());

                producer.send(session.createTextMessage("accepted"));
                assertThrows(JMSException.class, transacted::commit);
                assertEquals(1, brokers.second.depth(ORDERS));
            }
        }
    }

    @Test
    @DisplayName("a password that every broker refuses is still a security exception")
    void aWrongPasswordKeepsItsType() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        ScriptedBroker.AndHangUp wrong = new ScriptedBroker.AndHangUp(
                new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "no"));
        try (ScriptedBroker one = new ScriptedBroker(first, command -> wrong);
             ScriptedBroker other = new ScriptedBroker(second, command -> wrong)) {
            assertThrows(JMSSecurityException.class,
                    () -> factory(first, second).createConnection("app", "guess"));
            assertEquals(2, one.received.size() + other.received.size());
        }
    }

    @Test
    @DisplayName("the factory keeps its brokers through every other setting, and refuses a repeat")
    void theFactoryKeepsItsBrokers() {
        RelayMqConnectionFactory factory = factory(7001, 7002)
                .withClientId("app").withTls(null).withCredentials("app", "any".toCharArray());
        assertTrue(factory.toString().contains("127.0.0.1:7001, 127.0.0.1:7002,"),
                factory.toString());
        assertThrows(IllegalArgumentException.class, () -> factory.withFailover("127.0.0.1", 7002));
    }
}
