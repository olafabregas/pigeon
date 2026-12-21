package io.pigeon.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public class RabbitOutboxPublisher implements OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(RabbitOutboxPublisher.class);
    public static final String MESSAGE_ID_HEADER = "messageId";
    private static final long RETURN_GRACE_MS = 50;

    private final RabbitTemplate template;
    private final OutboxProperties props;
    private final AtomicBoolean resetSuggested = new AtomicBoolean();

    public RabbitOutboxPublisher(RabbitTemplate template, OutboxProperties props) {
        this.template = template;
        this.props = props;
    }

    @Override
    public PublishBatchResult publish(List<OutboxEvent> events) {
        if (events.isEmpty()) {
            return PublishBatchResult.of(Map.of());
        }
        if (resetSuggested.compareAndSet(true, false)) {
            resetConnection("previous transient confirm failure");
        }
        if (!brokerReachable()) {
            log.warn("broker unreachable; deferring {} outbox event(s) without burning attempts", events.size());
            resetSuggested.set(true);
            return PublishBatchResult.all(events, PublishOutcome.TRANSIENT, "broker unreachable");
        }

        // Insertion order = send order, so results and logs follow the batch.
        Map<UUID, CorrelationData> pending = new LinkedHashMap<>();
        Map<UUID, PublishOutcome> outcomes = new HashMap<>();
        Map<UUID, String> errors = new HashMap<>();
        boolean resetAfterSendFailure = false;
        for (OutboxEvent e : events) {
            try {
                CorrelationData cd = new CorrelationData(e.id().toString());
                pending.put(e.id(), cd);
                template.send(props.exchange(), e.eventType(), message(e), cd);
            } catch (RuntimeException ex) {
                pending.remove(e.id());
                PublishOutcome outcome = isTransient(ex)
                        ? PublishOutcome.TRANSIENT
                        : PublishOutcome.PERMANENT;
                outcomes.put(e.id(), outcome);
                errors.put(e.id(), "send failed: " + ex);
                log.warn("publish send failed for {} ({}): {}", e.id(), outcome, ex.toString());
                resetAfterSendFailure |= outcome == PublishOutcome.TRANSIENT;
            }
        }

        boolean sawConfirmTimeout = false;
        boolean sawChannelClosed = false;
        Map<UUID, CorrelationData> acked = new LinkedHashMap<>();
        for (Map.Entry<UUID, CorrelationData> en : pending.entrySet()) {
            Resolution resolution;
            if (sawConfirmTimeout) {
                // Don't burn N x confirmTimeout waiting on a dead confirm channel, but keep every confirm
                // that has already arrived: treating those as not awaited would publish them again.
                CorrelationData.Confirm done = en.getValue().getFuture().getNow(null);
                resolution = done != null
                        ? resolveConfirm(en.getKey(), en.getValue(), done)
                        : Resolution.transientFailure("not awaited: an earlier confirm in this batch timed out");
            } else {
                // Per-event timeout: do not share one deadline across the whole batch
                // (that made later events false-timeout and leave SENT stuck after outages).
                resolution = awaitConfirm(en.getKey(), en.getValue(), props.confirmTimeoutMs());
            }
            if (resolution == null) {
                // Broker acked. Whether it was also returned as unroutable is settled below, once per batch.
                acked.put(en.getKey(), en.getValue());
                continue;
            }
            outcomes.put(en.getKey(), resolution.outcome());
            if (resolution.error() != null) {
                errors.put(en.getKey(), resolution.error());
            }
            sawConfirmTimeout |= resolution.timedOut();
            sawChannelClosed |= resolution.channelClosed();
        }
        settleAcked(acked, outcomes, errors);

        if (sawConfirmTimeout || sawChannelClosed || resetAfterSendFailure) {
            // Stale channels after broker restart often deliver messages but never complete confirms.
            resetSuggested.set(true);
            resetConnection(sawConfirmTimeout ? "confirm timeout"
                    : sawChannelClosed ? "channel closed before confirm" : "send failed");
        }
        return PublishBatchResult.of(outcomes, errors);
    }

    /**
     * Acked events are CONFIRMED unless the broker also returned them as unroutable. A return arrives before
     * the ack, but give a late one a short grace period: once for the whole batch, not once per event, so a
     * routed batch is not slowed down by {@code RETURN_GRACE_MS} times its size.
     */
    private void settleAcked(Map<UUID, CorrelationData> acked, Map<UUID, PublishOutcome> outcomes,
                             Map<UUID, String> errors) {
        if (acked.isEmpty()) {
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(RETURN_GRACE_MS);
        while (System.nanoTime() < deadline
                && acked.values().stream().anyMatch(cd -> cd.getReturned() == null)) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        for (Map.Entry<UUID, CorrelationData> en : acked.entrySet()) {
            ReturnedMessage returned = en.getValue().getReturned();
            if (returned == null) {
                outcomes.put(en.getKey(), PublishOutcome.CONFIRMED);
            } else {
                log.warn("event {} not confirmed: ack=true returned=true", en.getKey());
                outcomes.put(en.getKey(), PublishOutcome.PERMANENT);
                errors.put(en.getKey(), "unroutable: message returned by broker (" + returned.getReplyText() + ")");
            }
        }
    }

    private record Resolution(PublishOutcome outcome, String error, boolean timedOut, boolean channelClosed) {
        static Resolution transientFailure(String error) {
            return new Resolution(PublishOutcome.TRANSIENT, error, false, false);
        }

        static Resolution timeout(String error) {
            return new Resolution(PublishOutcome.TRANSIENT, error, true, false);
        }

        static Resolution channelClosed(String error) {
            return new Resolution(PublishOutcome.TRANSIENT, error, false, true);
        }

        static Resolution permanentFailure(String error) {
            return new Resolution(PublishOutcome.PERMANENT, error, false, false);
        }
    }

    /** Waits for one confirm. Returns {@code null} when the broker acked, otherwise why it failed. */
    private Resolution awaitConfirm(UUID id, CorrelationData cd, long timeoutMs) {
        try {
            return resolveConfirm(id, cd, cd.getFuture().get(timeoutMs, TimeUnit.MILLISECONDS));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return Resolution.transientFailure("interrupted while waiting for broker confirm");
        } catch (TimeoutException te) {
            log.warn("event {} confirm timed out (transient)", id);
            return Resolution.timeout("broker confirm timed out after " + timeoutMs + " ms");
        } catch (Exception ex) {
            if (isTransient(ex)) {
                log.warn("event {} confirm failed (transient): {}", id, ex.toString());
                return Resolution.transientFailure("confirm failed: " + ex);
            }
            log.warn("event {} confirm failed (permanent): {}", id, ex.toString());
            return Resolution.permanentFailure("confirm failed: " + ex);
        }
    }

    /** Returns {@code null} for an ack, otherwise why the publish was not confirmed. */
    private static Resolution resolveConfirm(UUID id, CorrelationData cd, CorrelationData.Confirm c) {
        if (c.isAck()) {
            return null;
        }
        if (isChannelClosure(c.getReason())) {
            // Spring AMQP nacks every outstanding confirm when the channel or connection closes. The broker
            // never answered, so this is an outage, not a problem with the event: don't burn an attempt.
            log.warn("event {} not confirmed: channel closed before the broker answered (transient): {}",
                    id, c.getReason());
            return Resolution.channelClosed("channel closed before broker confirm: " + c.getReason());
        }
        log.warn("event {} not confirmed: ack=false returned={} reason={}",
                id, cd.getReturned() != null, c.getReason());
        return Resolution.permanentFailure(
                "broker nacked the publish" + (c.getReason() == null ? "" : ": " + c.getReason()));
    }

    /**
     * True for the nack reasons Spring AMQP generates when a channel shuts down with confirms outstanding:
     * "Channel closed by application" or the shutdown signal's message ("connection error; ...",
     * "clean connection shutdown; ...", "channel error; ..."). A nack sent by the broker itself has no reason.
     * A channel closed with reply-code 404 (for example a missing exchange) is a configuration error and
     * stays permanent.
     */
    static boolean isChannelClosure(String reason) {
        if (reason == null) {
            return false;
        }
        String r = reason.toLowerCase(Locale.ROOT);
        if (r.contains("reply-code=404")) {
            return false;
        }
        return r.contains("channel closed")
                || r.contains("connection error")
                || r.contains("channel error")
                || r.contains("connection shutdown")
                || r.contains("connection_forced");
    }

    private boolean brokerReachable() {
        ConnectionFactory cf = template.getConnectionFactory();
        try (var ignored = cf.createConnection()) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private void resetConnection(String reason) {
        ConnectionFactory cf = template.getConnectionFactory();
        if (cf instanceof CachingConnectionFactory caching) {
            log.warn("resetting RabbitMQ cached connection ({})", reason);
            caching.resetConnection();
        }
    }

    private static boolean isTransient(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            if (t instanceof AmqpConnectException
                    || t instanceof AmqpIOException
                    || t instanceof AmqpTimeoutException
                    || t instanceof TimeoutException
                    || t instanceof java.net.ConnectException
                    || t instanceof java.net.SocketException) {
                return true;
            }
            String msg = t.getMessage();
            if (msg != null) {
                String m = msg.toLowerCase();
                if (m.contains("connection refused")
                        || m.contains("connection reset")
                        || m.contains("broken pipe")
                        || m.contains("not available")
                        || m.contains("channel shutdown")) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public void deadLetter(OutboxEvent event) {
        try {
            template.send(props.deadLetterExchange(), "dead." + event.eventType(), message(event));
        } catch (AmqpException e) {
            log.warn("dead-letter publish failed for {}: {}", event.id(), e.toString());
        }
    }

    private Message message(OutboxEvent e) {
        return MessageBuilder.withBody(e.payload().getBytes(StandardCharsets.UTF_8))
                .setContentType("application/json")
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setHeader(MESSAGE_ID_HEADER, e.id().toString())
                .setMessageId(e.id().toString())
                .setType(e.eventType())
                .build();
    }
}
