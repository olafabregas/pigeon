package io.pigeon.outbox;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.OffsetDateTime;
import java.net.ConnectException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RabbitOutboxPublisherTest {

    @Test
    void sendFailureOnlyAffectsTheEventThatFailed() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory connectionFactory = mock(ConnectionFactory.class);
        Connection connection = mock(Connection.class);
        when(template.getConnectionFactory()).thenReturn(connectionFactory);
        when(connectionFactory.createConnection()).thenReturn(connection);
        AtomicInteger sends = new AtomicInteger();
        doAnswer(invocation -> {
            CorrelationData correlation = invocation.getArgument(3);
            if (sends.incrementAndGet() == 2) {
                throw new AmqpException("permanent send failure");
            }
            correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        List<OutboxEvent> events = List.of(event(), event(), event());
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(events);

        assertThat(result.get(events.get(0).id())).isEqualTo(PublishOutcome.CONFIRMED);
        assertThat(result.get(events.get(1).id())).isEqualTo(PublishOutcome.PERMANENT);
        assertThat(result.get(events.get(2).id())).isEqualTo(PublishOutcome.CONFIRMED);
        assertThat(sends).hasValue(3);
        assertThat(result.error(events.get(1).id())).contains("send failed").contains("permanent send failure");
        assertThat(result.error(events.get(0).id())).isNull();
        assertThat(result.error(events.get(2).id())).isNull();
    }

    @Test
    void transientSendFailureOnlyDefersTheEventThatFailed() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory connectionFactory = mock(ConnectionFactory.class);
        Connection connection = mock(Connection.class);
        when(template.getConnectionFactory()).thenReturn(connectionFactory);
        when(connectionFactory.createConnection()).thenReturn(connection);
        AtomicInteger sends = new AtomicInteger();
        doAnswer(invocation -> {
            CorrelationData correlation = invocation.getArgument(3);
            if (sends.incrementAndGet() == 2) {
                throw new AmqpIOException("connection reset", new ConnectException("connection reset"));
            }
            correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        List<OutboxEvent> events = List.of(event(), event(), event());
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(events);

        assertThat(result.get(events.get(0).id())).isEqualTo(PublishOutcome.CONFIRMED);
        assertThat(result.get(events.get(1).id())).isEqualTo(PublishOutcome.TRANSIENT);
        assertThat(result.get(events.get(2).id())).isEqualTo(PublishOutcome.CONFIRMED);
        assertThat(sends).hasValue(3);
        assertThat(result.error(events.get(1).id())).contains("send failed").contains("connection reset");
    }

    @Test
    void delayedUnroutableReturnPreventsFalseConfirm() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory connectionFactory = mock(ConnectionFactory.class);
        Connection connection = mock(Connection.class);
        when(template.getConnectionFactory()).thenReturn(connectionFactory);
        when(connectionFactory.createConnection()).thenReturn(connection);
        doAnswer(invocation -> {
            CorrelationData correlation = invocation.getArgument(3);
            correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
            new Thread(() -> {
                try {
                    Thread.sleep(10);
                    correlation.setReturned(new ReturnedMessage(
                            MessageBuilder.withBody("{}".getBytes()).build(),
                            312, "NO_ROUTE", "pigeon.events", "order.created"));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        OutboxEvent event = event();
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(List.of(event));

        assertThat(result.get(event.id())).isEqualTo(PublishOutcome.PERMANENT);
        assertThat(result.error(event.id())).contains("unroutable").contains("NO_ROUTE");
    }

    @Test
    void routedBatchIsNotSlowedDownPerEvent() {
        RabbitTemplate template = templateConfirming((correlation, n) ->
                correlation.getFuture().complete(new CorrelationData.Confirm(true, null)));

        List<OutboxEvent> events = new java.util.ArrayList<>();
        for (int i = 0; i < 50; i++) {
            events.add(event());
        }
        long started = System.nanoTime();
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(events);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;

        assertThat(events).allSatisfy(e -> assertThat(result.get(e.id())).isEqualTo(PublishOutcome.CONFIRMED));
        // The return grace period is paid once per batch (50 ms), not once per event (50 x 50 ms = 2.5 s).
        assertThat(elapsedMs).isLessThan(1_000);
    }

    @Test
    void nackFromAClosedChannelIsTransient() {
        RabbitTemplate template = templateConfirming((correlation, n) ->
                correlation.getFuture().complete(new CorrelationData.Confirm(false,
                        "connection error; protocol method: #method<connection.close>(reply-code=320, "
                                + "reply-text=CONNECTION_FORCED - broker forced connection closure, "
                                + "class-id=0, method-id=0)")));

        OutboxEvent event = event();
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(List.of(event));

        assertThat(result.get(event.id())).isEqualTo(PublishOutcome.TRANSIENT);
        assertThat(result.error(event.id())).contains("channel closed before broker confirm");
    }

    @Test
    void channelClosedByApplicationIsTransient() {
        RabbitTemplate template = templateConfirming((correlation, n) ->
                correlation.getFuture().complete(new CorrelationData.Confirm(false, "Channel closed by application")));

        OutboxEvent event = event();
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(List.of(event));

        assertThat(result.get(event.id())).isEqualTo(PublishOutcome.TRANSIENT);
    }

    @Test
    void brokerNackWithoutReasonStaysPermanent() {
        RabbitTemplate template = templateConfirming((correlation, n) ->
                correlation.getFuture().complete(new CorrelationData.Confirm(false, null)));

        OutboxEvent event = event();
        PublishBatchResult result = new RabbitOutboxPublisher(template, OutboxProperties.defaults())
                .publish(List.of(event));

        assertThat(result.get(event.id())).isEqualTo(PublishOutcome.PERMANENT);
        assertThat(result.error(event.id())).isEqualTo("broker nacked the publish");
    }

    @Test
    void missingExchangeStaysPermanent() {
        assertThat(RabbitOutboxPublisher.isChannelClosure("channel error; protocol method: "
                + "#method<channel.close>(reply-code=404, reply-text=NOT_FOUND - no exchange 'x')")).isFalse();
        assertThat(RabbitOutboxPublisher.isChannelClosure(null)).isFalse();
        assertThat(RabbitOutboxPublisher.isChannelClosure("Channel closed by application")).isTrue();
    }

    @Test
    void confirmsAlreadyReceivedAfterATimeoutAreNotRepublished() {
        // The first event never gets a confirm; the other two are acked straight away.
        RabbitTemplate template = templateConfirming((correlation, n) -> {
            if (n > 1) {
                correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
            }
        });
        OutboxProperties defaults = OutboxProperties.defaults();
        OutboxProperties props = new OutboxProperties(defaults.enabled(), defaults.batchSize(),
                defaults.pollIntervalMs(), defaults.maxAttempts(), defaults.baseBackoffMs(), defaults.maxBackoffMs(),
                defaults.backoffJitter(), 100, defaults.brokerDownBackoffMs(), defaults.sentRetentionMs(),
                defaults.deadRetentionMs(), defaults.sentCleanupIntervalMs(), defaults.claimLeaseMs(),
                defaults.flyway(), defaults.health(), defaults.exchange(), defaults.deadLetterExchange(),
                defaults.deadLetterQueue());

        List<OutboxEvent> events = List.of(event(), event(), event());
        PublishBatchResult result = new RabbitOutboxPublisher(template, props).publish(events);

        assertThat(result.get(events.get(0).id())).isEqualTo(PublishOutcome.TRANSIENT);
        assertThat(result.error(events.get(0).id())).contains("timed out");
        assertThat(result.get(events.get(1).id())).isEqualTo(PublishOutcome.CONFIRMED);
        assertThat(result.get(events.get(2).id())).isEqualTo(PublishOutcome.CONFIRMED);
    }

    /** A template whose sends complete (or leave pending) each confirm; {@code n} counts sends from 1. */
    private static RabbitTemplate templateConfirming(
            java.util.function.BiConsumer<CorrelationData, Integer> onSend) {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory connectionFactory = mock(ConnectionFactory.class);
        Connection connection = mock(Connection.class);
        when(template.getConnectionFactory()).thenReturn(connectionFactory);
        when(connectionFactory.createConnection()).thenReturn(connection);
        AtomicInteger sends = new AtomicInteger();
        doAnswer(invocation -> {
            onSend.accept(invocation.getArgument(3), sends.incrementAndGet());
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));
        return template;
    }

    private static OutboxEvent event() {
        return new OutboxEvent(UUID.randomUUID(), "order", "1", "order.created",
                "{}", 0, OffsetDateTime.now());
    }
}
