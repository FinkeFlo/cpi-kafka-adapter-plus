/*-
 * #%L
 * Kafka Adapter Plus
 * %%
 * Copyright (C) 2026 Florian Kube
 * %%
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 * #L%
 */
package com.finkeflo.cpi.kafka;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.camel.impl.DefaultCamelContext;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupMaxSizeReachedException;
import org.apache.kafka.common.errors.InconsistentGroupProtocolException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * What one scheduler tick of the sender does when the Kafka client's {@code poll()} fails, for each
 * kind of failure and for each poll that can fail: the emit poll that fetches records, the keep-alive
 * poll between two emit cycles and the keep-alive poll during an auto-pause. All first decide which
 * kind of failure it is (credentials, permissions or certificates rejected; the static member fenced;
 * the adapter's class space replaced; anything else) and run that kind's handler. Only "anything
 * else" is handled differently: the emit poll counts it towards a reconnect, the keep-alive polls only
 * warn about it, unless it is an {@link Error}.
 *
 * <p>No broker: the Kafka client is a real {@link KafkaConsumer} whose {@code poll()} throws.
 */
public class ConsumerPollFailureTest {

    private static final String CONSUMER = CpiKafkaPlusConsumer.class.getName();
    private static final String CIRCUIT_BREAKER = ConsumerCircuitBreaker.class.getName();

    /** The text OSGi puts into a class load over the purged revision of an updated adapter. */
    private static final String WIRING_GONE = "Unable to load class "
            + "'org.apache.kafka.clients.consumer.internals.ConsumerCoordinator$3' because the bundle wiring "
            + "for com.finkeflo.cpi.kafka.cpi-kafka-adapter-plus is no longer valid.";

    private static final String STOPPED_BY_CREDENTIALS = "Non-retryable Kafka consumer poll failure detected "
            + "for topic='orders' group='g' (%s). Polling has been stopped by error policy. Fix credentials, "
            + "permissions, or certificates and redeploy the integration flow to resume consumption.";

    private static final String STOPPED_BY_CLASS_SPACE = "The adapter bundle was updated while this "
            + "integration flow was running; the class space of this route (topic='orders' group='g') is gone "
            + "and cannot be recovered from inside the adapter. Polling has been stopped. Redeploy the "
            + "integration flow to bind it to the new adapter version.";

    /** The two polls of a tick. */
    private enum Path {
        /** The first tick after the start: an emit cycle, whose poll fetches records. */
        EMIT,
        /** A tick between two emit cycles: the keep-alive poll, which only drives the group protocol. */
        KEEP_ALIVE,
        /** A tick during an auto-pause: the circuit breaker's keep-alive poll. */
        AUTO_PAUSE
    }

    private DefaultCamelContext ctx;
    private final List<FailingKafkaConsumer> clients = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        ctx = new DefaultCamelContext();
        ctx.addComponent("cpi-kafka-plus", new CpiKafkaPlusComponent());
        ctx.start();
    }

    @After
    public void tearDown() throws Exception {
        for (FailingKafkaConsumer client : clients) {
            client.release();
        }
        ctx.close();
    }

    // --- credentials, permissions or certificates rejected: stop polling until a redeploy ---

    @Test
    public void rejectedCredentialsStopTheEmitPoll() throws Exception {
        SaslAuthenticationException failure = new SaslAuthenticationException("bad credentials");
        Tick tick = tick(Path.EMIT, failure);

        Assert.assertSame(failure, tick.thrown);
        assertStoppedByErrorPolicy(tick, String.format(STOPPED_BY_CREDENTIALS, "SaslAuthenticationException"));
        assertFailedLineFirst(tick, "poll: NON-RETRYABLE failure state active");
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void rejectedCredentialsStopTheKeepAlivePoll() throws Exception {
        SaslAuthenticationException failure = new SaslAuthenticationException("bad credentials");
        Tick tick = tick(Path.KEEP_ALIVE, failure);

        assertSwallowed(tick);
        assertStoppedByErrorPolicy(tick, String.format(STOPPED_BY_CREDENTIALS, "SaslAuthenticationException"));
        assertNotLogged(tick, "poll: FAILED");
        assertNextTickDoesNotPoll(tick);
    }

    // --- static member fenced (KIP-345): close, then cool down before the rebuild ---

    @Test
    public void aFencedInstanceCoolsDownTheEmitPoll() throws Exception {
        FencedInstanceIdException failure = new FencedInstanceIdException("fenced");
        Tick tick = tick(Path.EMIT, failure);

        Assert.assertSame(failure, tick.thrown);
        assertFencedCooldown(tick);
        assertFailedLineFirst(tick, "poll: FencedInstanceIdException");
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void aFencedInstanceCoolsDownTheKeepAlivePoll() throws Exception {
        FencedInstanceIdException failure = new FencedInstanceIdException("fenced");
        Tick tick = tick(Path.KEEP_ALIVE, failure);

        assertSwallowed(tick);
        assertFencedCooldown(tick);
        assertNotLogged(tick, "poll: FAILED");
        assertNextTickDoesNotPoll(tick);
    }

    // --- the adapter's class space was replaced by an update: stop polling until a redeploy ---

    @Test
    public void aGoneClassSpaceStopsTheEmitPoll() throws Exception {
        NoClassDefFoundError failure = new NoClassDefFoundError(
                "org/apache/kafka/clients/consumer/internals/ConsumerCoordinator$3");
        failure.initCause(new ClassNotFoundException(WIRING_GONE));
        Tick tick = tick(Path.EMIT, failure);

        Assert.assertTrue(String.valueOf(tick.thrown), tick.thrown instanceof RuntimeException);
        Assert.assertEquals("Non-Exception Throwable from poll: java.lang.NoClassDefFoundError",
                tick.thrown.getMessage());
        Assert.assertSame(failure, tick.thrown.getCause());
        assertStoppedByClassSpace(tick);
        assertFailedLineFirst(tick, "poll.bundle-wiring-invalid");
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void aGoneClassSpaceStopsTheKeepAlivePoll() throws Exception {
        KafkaException failure = new KafkaException("Unexpected error in join group response",
                new ClassNotFoundException(WIRING_GONE));
        Tick tick = tick(Path.KEEP_ALIVE, failure);

        assertSwallowed(tick);
        assertStoppedByClassSpace(tick);
        assertNotLogged(tick, "poll: FAILED");
        assertNextTickDoesNotPoll(tick);
    }

    /**
     * An {@code Error} such as the {@code NoClassDefFoundError} of a purged class space is classified
     * by the keep-alive poll as well (#243). Before, it escaped unclassified, and in SCHEDULED mode
     * only the next emit cycle, up to hours later, stopped polling.
     */
    @Test
    public void aGoneClassSpaceStopsTheKeepAlivePollOnAnErrorToo() throws Exception {
        NoClassDefFoundError failure = new NoClassDefFoundError(
                "org/apache/kafka/clients/consumer/internals/ConsumerCoordinator$3");
        failure.initCause(new ClassNotFoundException(WIRING_GONE));
        Tick tick = tick(Path.KEEP_ALIVE, failure);

        assertSwallowed(tick);
        assertStoppedByClassSpace(tick);
        assertNotLogged(tick, "keepAlivePoll: FAILED");
        assertNextTickDoesNotPoll(tick);
    }

    // --- the keep-alive poll during an auto-pause: the same handlers (#243) ---

    @Test
    public void rejectedCredentialsStopTheAutoPauseKeepAlivePoll() throws Exception {
        SaslAuthenticationException failure = new SaslAuthenticationException("bad credentials");
        Tick tick = tick(Path.AUTO_PAUSE, failure);

        assertSwallowed(tick);
        assertStoppedByErrorPolicy(tick, String.format(STOPPED_BY_CREDENTIALS, "SaslAuthenticationException"));
        assertNotLogged(tick, "keepalive poll failed during auto-pause");
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void aFencedInstanceCoolsDownTheAutoPauseKeepAlivePoll() throws Exception {
        FencedInstanceIdException failure = new FencedInstanceIdException("fenced");
        Tick tick = tick(Path.AUTO_PAUSE, failure);

        assertSwallowed(tick);
        assertFencedCooldown(tick);
        assertNotLogged(tick, "keepalive poll failed during auto-pause");
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void aGoneClassSpaceStopsTheAutoPauseKeepAlivePoll() throws Exception {
        NoClassDefFoundError failure = new NoClassDefFoundError(
                "org/apache/kafka/clients/consumer/internals/ConsumerCoordinator$3");
        failure.initCause(new ClassNotFoundException(WIRING_GONE));
        Tick tick = tick(Path.AUTO_PAUSE, failure);

        assertSwallowed(tick);
        assertStoppedByClassSpace(tick);
        assertNextTickDoesNotPoll(tick);
    }

    @Test
    public void aWakeupEndsTheAutoPauseKeepAlivePollWithoutAFailure() throws Exception {
        Tick tick = tick(Path.AUTO_PAUSE, new WakeupException());

        assertSwallowed(tick);
        assertUntouched(tick);
        Assert.assertTrue(tick.tracing.published.isEmpty());
        assertLogged(tick, "INFO " + CIRCUIT_BREAKER + " - [CPI-KAFKA-PLUS-DIAG] poll: received wakeup signal "
                + "during auto-pause");
    }

    // --- anything else: the emit poll counts it towards a reconnect, the keep-alive polls only warn ---

    @Test
    public void anyOtherFailureCountsTowardsAReconnectOnTheEmitPoll() throws Exception {
        TimeoutException failure = new TimeoutException("broker timeout");
        Tick tick = tick(Path.EMIT, failure);

        Assert.assertSame(failure, tick.thrown);
        Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
        Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
        Assert.assertEquals(1, tick.field("consecutivePollFailures"));
        long firstFailure = (Long) tick.field("firstPollFailureMs");
        Assert.assertTrue(firstFailure >= tick.startedMs && firstFailure <= tick.endedMs);
        assertClientKept(tick);
        assertPublishedOnce(tick, failure);
        assertLogged(tick, failedLine(failure));
        assertNotLogged(tick, "poll: closing consumer for reconnect");
        assertNotLogged(tick, "does not use TLS");
    }

    @Test
    public void anyOtherFailureNamesAMissingTlsOnTheEmitPoll() throws Exception {
        TimeoutException failure = new TimeoutException("broker timeout");
        Tick tick = tick(Path.EMIT, failure, "PLAINTEXT");

        Assert.assertSame(failure, tick.thrown);
        Assert.assertEquals(1, tick.field("consecutivePollFailures"));
        assertPublishedOnce(tick, failure);
        int failed = indexOf(tick, failedLine(failure));
        int hint = indexOf(tick, "WARN " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: securityProtocol=PLAINTEXT "
                + "does not use TLS.");
        Assert.assertTrue(tick.log(), failed >= 0 && hint > failed);
    }

    @Test
    public void anyOtherFailureIsOnlyWarnedAboutByTheKeepAlivePoll() throws Exception {
        TimeoutException failure = new TimeoutException("broker timeout");
        Tick tick = tick(Path.KEEP_ALIVE, failure, "PLAINTEXT");

        assertSwallowed(tick);
        assertUntouched(tick);
        Assert.assertTrue(tick.tracing.published.isEmpty());
        assertLogged(tick, "WARN " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] keepAlivePoll: best-effort poll "
                + "failed: broker timeout");
        assertNotLogged(tick, "poll: FAILED");
        assertNotLogged(tick, "does not use TLS");
    }

    @Test
    public void anyOtherFailureIsWarnedAboutOnceAMinuteDuringAnAutoPause() throws Exception {
        TimeoutException failure = new TimeoutException("broker timeout");
        Tick tick = tick(Path.AUTO_PAUSE, failure);

        assertSwallowed(tick);
        assertUntouched(tick);
        Assert.assertTrue(tick.tracing.published.isEmpty());
        String warning = "WARN " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: keepalive poll failed during "
                + "auto-pause: broker timeout";
        assertLogged(tick, warning);

        // In STREAMING mode the next tick follows about a second later.
        List<String> next = new ArrayList<>();
        runTick(tick, next);
        Assert.assertEquals(2, tick.client.polls);
        Assert.assertNull(tick.thrown);
        Assert.assertEquals("no second WARN within a minute", -1, indexOf(next, warning));

        tick.set("lastAutoPauseKeepAliveWarnMs", System.currentTimeMillis() - 60_000L);
        List<String> later = new ArrayList<>();
        runTick(tick, later);
        Assert.assertTrue("a WARN again after a minute: " + later, indexOf(later, warning) >= 0);
    }

    /** An {@code Error} is no best-effort matter: it counts as it does on the emit poll (#243). */
    @Test
    public void anyOtherErrorCountsTowardsAReconnectOnTheKeepAlivePolls() throws Exception {
        for (Path path : new Path[] {Path.KEEP_ALIVE, Path.AUTO_PAUSE}) {
            String poll = path == Path.KEEP_ALIVE ? "keepAlivePoll" : "autoPauseKeepAlivePoll";
            OutOfMemoryError failure = new OutOfMemoryError("Java heap space");
            Tick tick = tick(path, failure);

            Assert.assertTrue(String.valueOf(tick.thrown), tick.thrown instanceof RuntimeException);
            Assert.assertEquals("Non-Exception Throwable from " + poll + ": java.lang.OutOfMemoryError",
                    tick.thrown.getMessage());
            Assert.assertSame(failure, tick.thrown.getCause());
            Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
            Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
            Assert.assertEquals(1, tick.field("consecutivePollFailures"));
            assertClientKept(tick);
            assertPublishedOnce(tick, failure);
            assertLogged(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] " + poll + ": FAILED topic='orders' "
                    + "group='g' exClass=java.lang.OutOfMemoryError exMsg='Java heap space' causeClass=null "
                    + "causeMsg='null' topStack=");
            assertNotLogged(tick, "best-effort poll failed");
            assertNotLogged(tick, "keepalive poll failed during auto-pause");
        }
    }

    // --- a failure of more than one kind: the first kind in the order above wins, in both polls ---

    @Test
    public void rejectedCredentialsWinOverAFencedInstance() throws Exception {
        for (Path path : Path.values()) {
            Tick tick = tick(path, new SaslAuthenticationException("bad credentials",
                    new FencedInstanceIdException("fenced")));
            assertStoppedByErrorPolicy(tick, String.format(STOPPED_BY_CREDENTIALS, "SaslAuthenticationException"));
        }
    }

    @Test
    public void rejectedCredentialsWinOverAGoneClassSpace() throws Exception {
        for (Path path : Path.values()) {
            Tick tick = tick(path, new SslAuthenticationException("SSL handshake failed",
                    new ClassNotFoundException(WIRING_GONE)));
            assertStoppedByErrorPolicy(tick, String.format(STOPPED_BY_CREDENTIALS, "SslAuthenticationException"));
            assertNotLogged(tick, "poll.bundle-wiring-invalid");
        }
    }

    @Test
    public void aFencedInstanceWinsOverAGoneClassSpace() throws Exception {
        for (Path path : Path.values()) {
            Tick tick = tick(path, new FencedInstanceIdException("fenced", new ClassNotFoundException(WIRING_GONE)));
            assertFencedCooldown(tick);
            assertNotLogged(tick, "poll.bundle-wiring-invalid");
        }
    }

    // --- the broker rejects the consumer group protocol (#326): fall back to Classic once, no cooldown ---

    /** The broker's answer to a consumer-protocol heartbeat from Kafka 3.9 or with group.version=0. */
    private static final String PROTOCOL_UNSUPPORTED = "The cluster does not support the new CONSUMER group "
            + "protocol. Set group.protocol=classic on the consumer configs to revert to the CLASSIC protocol "
            + "until the cluster is upgraded.";
    private static final String UPGRADE_DISABLED =
            "Cannot upgrade classic group g to consumer group because online upgrade is disabled.";
    private static final String INCONSISTENT = "The group member's supported protocols are incompatible with "
            + "those of existing members or first group member tried to join with empty protocol type or empty "
            + "protocol list.";

    @Test
    public void protocolFallbackRebuildsWithClassic() throws Exception {
        for (Path path : Path.values()) {
            UnsupportedVersionException failure = new UnsupportedVersionException(PROTOCOL_UNSUPPORTED);
            Tick tick = tick(path, failure, "SASL_SSL", GroupProtocol.CONSUMER, false);

            if (path == Path.EMIT) {
                Assert.assertSame(failure, tick.thrown);
            } else {
                assertSwallowed(tick);
            }
            Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());
            assertFellBack(tick);
            Properties props = tick.consumer.buildConsumerProperties();
            Assert.assertFalse(props.containsKey(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
            Assert.assertEquals(30_000, props.get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG));
            Assert.assertEquals(1, count(tick.lines, "consumer.groupProtocol.fallback"));
            assertLogged(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.fallback "
                    + "topic=orders groupId=g reason='the cluster does not support the consumer group protocol "
                    + "(KIP-848)' exception=org.apache.kafka.common.errors.UnsupportedVersionException message='"
                    + PROTOCOL_UNSUPPORTED + "'");

            // No cooldown: the very next tick polls the rebuilt client. The same failure again is not a
            // second fallback; under Classic it is just a failure.
            List<String> next = new ArrayList<>();
            FailingKafkaConsumer rebuilt = runTickWith(tick, new UnsupportedVersionException(PROTOCOL_UNSUPPORTED),
                    next);
            Assert.assertEquals(1, rebuilt.polls);
            Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());
            Assert.assertEquals(String.join("\n", next), 0, count(next, "consumer.groupProtocol.fallback"));
        }
    }

    @Test
    public void upgradeDisabledFallsBackOnlyBeforeTheFirstJoin() throws Exception {
        Tick beforeJoin = tick(Path.EMIT, new GroupIdNotFoundException(UPGRADE_DISABLED), "SASL_SSL",
                GroupProtocol.CONSUMER, false);
        Assert.assertEquals(GroupProtocol.CLASSIC, beforeJoin.consumer.currentGroupProtocol());
        assertFellBack(beforeJoin);
        assertLogged(beforeJoin, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.fallback "
                + "topic=orders groupId=g reason='the broker does not upgrade the classic group to the consumer "
                + "group protocol' exception=org.apache.kafka.common.errors.GroupIdNotFoundException message='"
                + UPGRADE_DISABLED + "'");

        // After the join it ended the client: rebuilt on the consumer protocol, no fallback.
        Tick afterJoin = tick(Path.EMIT, new GroupIdNotFoundException(UPGRADE_DISABLED), "SASL_SSL",
                GroupProtocol.CONSUMER, true);
        Assert.assertEquals(GroupProtocol.CONSUMER, afterJoin.consumer.currentGroupProtocol());
        assertClientFailed(afterJoin);
        assertNotLogged(afterJoin, "consumer.groupProtocol.fallback");
    }

    @Test
    public void fallbackSurvivesReconnectRebuildAndResetsOnStart() throws Exception {
        Tick tick = tick(Path.EMIT, new UnsupportedVersionException(PROTOCOL_UNSUPPORTED), "PLAINTEXT",
                GroupProtocol.CONSUMER, false);
        Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());
        GroupProtocolSelector fellBack = (GroupProtocolSelector) tick.field("protocolSelector");

        List<String> lines = new ArrayList<>();
        FailingKafkaConsumer last = null;
        for (int i = 0; i < 5; i++) {
            last = runTickWith(tick, new TimeoutException("broker timeout"), lines);
        }
        Assert.assertEquals("the fifth network failure closed the client for a reconnect", 1, last.closes);
        Assert.assertEquals(Boolean.FALSE, tick.field("initialized"));
        Assert.assertEquals(1, count(lines, "poll: closing consumer for reconnect"));
        Assert.assertTrue(String.join("\n", lines), lines.stream().anyMatch(line ->
                line.contains("poll: closing consumer for reconnect") && line.contains("groupProtocol=classic")
                        && !line.contains("Group Protocol = Classic")));
        Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());
        Assert.assertSame(fellBack, tick.field("protocolSelector"));
        Assert.assertFalse(tick.consumer.buildConsumerProperties().containsKey(ConsumerConfig.GROUP_PROTOCOL_CONFIG));

        tick.consumer.doStop();
        tick.consumer.doStart();
        try {
            GroupProtocolSelector restarted = (GroupProtocolSelector) tick.field("protocolSelector");
            Assert.assertNotSame(fellBack, restarted);
            Assert.assertNull(restarted.fallbackReason());
            Assert.assertEquals(CpiKafkaPlusConsumer.initialGroupProtocol((CpiKafkaPlusEndpoint) tick.consumer.getEndpoint()),
                    tick.consumer.currentGroupProtocol());
        } finally {
            tick.consumer.doStop();
        }
    }

    @Test
    public void aReconnectUnderTheConsumerProtocolBeforeAJoinNamesTheClassicSwitch() throws Exception {
        Tick tick = tick(Path.EMIT, new TimeoutException("broker timeout"), "SASL_SSL", GroupProtocol.CONSUMER,
                false);
        List<String> lines = new ArrayList<>(tick.lines);
        for (int i = 0; i < 4; i++) {
            runTickWith(tick, new TimeoutException("broker timeout"), lines);
        }
        Assert.assertTrue(String.join("\n", lines), lines.stream().anyMatch(line ->
                line.contains("poll: closing consumer for reconnect") && line.contains("groupProtocol=consumer")
                        && line.contains("Group Protocol = Classic")));
        Assert.assertEquals(GroupProtocol.CONSUMER, tick.consumer.currentGroupProtocol());
    }

    // --- static member conflicts under the consumer protocol: a longer cooldown, never a fallback ---

    @Test
    public void unreleasedInstanceIdUsesConsumerCooldown() throws Exception {
        UnreleasedInstanceIdException failure = new UnreleasedInstanceIdException("Static member m with "
                + "instance id g-0 cannot join the group because the instance id is owned by n member.");
        Tick tick = tick(Path.EMIT, failure, "SASL_SSL", GroupProtocol.CONSUMER, true);

        Assert.assertSame(failure, tick.thrown);
        assertConsumerCooldown(tick, "UnreleasedInstanceIdException");
        Assert.assertEquals(GroupProtocol.CONSUMER, tick.consumer.currentGroupProtocol());
    }

    /** A Classic incarnation with the same static id took the group back (Task 1, finding 8c). */
    @Test
    public void notAConsumerGroupCoolsDownWithoutAFallback() throws Exception {
        GroupIdNotFoundException failure = new GroupIdNotFoundException("Group g is not a consumer group.");
        Tick tick = tick(Path.KEEP_ALIVE, failure, "SASL_SSL", GroupProtocol.CONSUMER, false);

        assertSwallowed(tick);
        assertConsumerCooldown(tick, "GroupIdNotFoundException");
        Assert.assertEquals(GroupProtocol.CONSUMER, tick.consumer.currentGroupProtocol());
        assertNotLogged(tick, "consumer.groupProtocol.fallback");
    }

    @Test
    public void theFencedCooldownBaseDependsOnTheGroupProtocol() {
        Assert.assertEquals(40_000L, CpiKafkaPlusConsumer.fencedCooldownBaseMs(GroupProtocol.CLASSIC));
        Assert.assertEquals(50_000L, CpiKafkaPlusConsumer.fencedCooldownBaseMs(GroupProtocol.CONSUMER));
    }

    // --- joined once: set by the assignment callback, reset by each new client ---

    @Test
    public void joinedOnceIsResetPerConsumerInstance() throws Exception {
        CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint("cpi-kafka-plus:orders"
                + "?bootstrapServers=localhost:9092&groupId=g&securityProtocol=PLAINTEXT");
        CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, exchange -> { });
        consumer.useGroupProtocolForTest(GroupProtocol.CONSUMER);
        Tick tick = new Tick(consumer, null, new RecordingTracingHelper(endpoint), null);
        tick.set("tracingHelper", tick.tracing);

        // An idle member on a 1-partition topic gets an empty assignment and has still joined.
        consumer.rebalanceCommitHook().onAssigned(Collections.emptyList());
        Assert.assertEquals(Boolean.TRUE, tick.field("joinedOnce"));

        Method create = CpiKafkaPlusConsumer.class.getDeclaredMethod("createKafkaConsumer");
        create.setAccessible(true);
        List<String> lines = capture(() -> Assert.assertEquals(Boolean.TRUE, create.invoke(consumer)));
        try {
            Assert.assertEquals(Boolean.FALSE, tick.field("joinedOnce"));
            Object instanceId = consumer.buildConsumerProperties().get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
            Assert.assertEquals(String.join("\n", lines), 1, count(lines, "consumer.groupProtocol.selected"));
            Assert.assertTrue(String.join("\n", lines), indexOf(lines, "ERROR " + CONSUMER
                    + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.selected topic=orders groupId=g "
                    + "groupProtocol=consumer groupInstanceId=" + (instanceId != null ? instanceId : "none")) >= 0);

            consumer.rebalanceCommitHook().onAssigned(Collections.emptyList());
            Assert.assertEquals(Boolean.TRUE, tick.field("joinedOnce"));
        } finally {
            Method close = CpiKafkaPlusConsumer.class.getDeclaredMethod("closeConsumerQuietly");
            close.setAccessible(true);
            close.invoke(consumer);
        }
    }

    // --- stranded: after the fallback the Classic member is refused by the consumer-protocol group ---

    @Test
    public void inconsistentProtocolAfterFallbackLogsStrandedOnce() throws Exception {
        Tick tick = tick(Path.EMIT, new UnsupportedVersionException(PROTOCOL_UNSUPPORTED), "SASL_SSL",
                GroupProtocol.CONSUMER, false);
        Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());

        List<String> first = new ArrayList<>();
        runTickWith(tick, new InconsistentGroupProtocolException(INCONSISTENT), first);
        Assert.assertEquals(GroupProtocol.CLASSIC, tick.consumer.currentGroupProtocol());
        Assert.assertEquals("the normal reconnect path counts it", 1, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0, count(first, "consumer.groupProtocol.fallback"));
        Assert.assertEquals(String.join("\n", first), 1, count(first, "consumer.groupProtocol.stranded"));
        Assert.assertTrue(String.join("\n", first), indexOf(first, "ERROR " + CONSUMER
                + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.stranded topic=orders groupId=g "
                + "fallbackReason='the cluster does not support the consumer group protocol (KIP-848)' message='"
                + INCONSISTENT.replace("'", "''") + "' action='redeploy the integration flow once the "
                + "consumer-protocol members of the group are gone, or check the broker policy "
                + "group.consumer.migration.policy'") >= 0);

        List<String> again = new ArrayList<>();
        runTickWith(tick, new InconsistentGroupProtocolException(INCONSISTENT), again);
        Assert.assertEquals("throttled for 5 minutes", 0, count(again, "consumer.groupProtocol.stranded"));

        tick.set("lastStrandedLogMs", System.currentTimeMillis() - 300_000L);
        List<String> later = new ArrayList<>();
        runTickWith(tick, new InconsistentGroupProtocolException(INCONSISTENT), later);
        Assert.assertEquals(1, count(later, "consumer.groupProtocol.stranded"));
    }

    @Test
    public void inconsistentProtocolWithoutFallbackIsNotStranded() throws Exception {
        for (GroupProtocol protocol : new GroupProtocol[] {GroupProtocol.CONSUMER, GroupProtocol.CLASSIC}) {
            Tick tick = tick(Path.EMIT, new InconsistentGroupProtocolException(INCONSISTENT), "SASL_SSL",
                    protocol, false);
            Assert.assertEquals(protocol, tick.consumer.currentGroupProtocol());
            if (protocol == GroupProtocol.CONSUMER) {
                // A consumer-protocol client the broker refused is over: rebuilt, not counted.
                assertClientFailed(tick);
            } else {
                Assert.assertEquals(1, tick.field("consecutivePollFailures"));
            }
            assertNotLogged(tick, "consumer.groupProtocol.stranded");
            assertNotLogged(tick, "consumer.groupProtocol.fallback");
        }
    }

    // --- a fatal group error under the consumer protocol: the client is over, rebuild it ---

    private static final String GROUP_DELETED = "Consumer group g not found.";

    @Test
    public void aFatalGroupErrorRebuildsTheClient() throws Exception {
        for (Path path : Path.values()) {
            GroupIdNotFoundException failure = new GroupIdNotFoundException(GROUP_DELETED);
            Tick tick = tick(path, failure, "SASL_SSL", GroupProtocol.CONSUMER, true);

            if (path == Path.EMIT) {
                Assert.assertSame(failure, tick.thrown);
                assertFailedLineFirst(tick, "consumer.groupProtocol.clientFailed");
            } else {
                assertSwallowed(tick);
                assertNotLogged(tick, "poll: FAILED");
            }
            assertClientFailed(tick);
            assertLogged(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.clientFailed "
                    + "topic=orders groupId=g exception=org.apache.kafka.common.errors.GroupIdNotFoundException "
                    + "message='" + GROUP_DELETED + "' joinedOnce=true attempt=1 nextRebuildInMs=0 "
                    + "action='rebuilding the consumer on the next poll'");
            Assert.assertEquals(GroupProtocol.CONSUMER, tick.consumer.currentGroupProtocol());
            assertNotLogged(tick, "consumer.groupProtocol.fallback");
            assertNotLogged(tick, "poll: closing consumer for reconnect");
        }
    }

    @Test
    public void aFatalGroupErrorBeforeTheJoinNamesTheClassicSwitch() throws Exception {
        Tick tick = tick(Path.EMIT, new GroupIdNotFoundException(GROUP_DELETED), "SASL_SSL", GroupProtocol.CONSUMER,
                false);
        assertClientFailed(tick);
        assertLogged(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] consumer.groupProtocol.clientFailed "
                + "topic=orders groupId=g exception=org.apache.kafka.common.errors.GroupIdNotFoundException "
                + "message='" + GROUP_DELETED + "' joinedOnce=false attempt=1 nextRebuildInMs=0 "
                + "action='rebuilding the consumer on the next poll; "
                + "the consumer group protocol has not joined the group yet, Group Protocol = Classic forces this "
                + "channel onto the classic protocol'");
        Assert.assertEquals("no fallback: the group was deleted, the broker supports the protocol",
                GroupProtocol.CONSUMER, tick.consumer.currentGroupProtocol());
    }

    /**
     * kafka-clients 4.4 throws a fatal heartbeat error from one poll only; the member is then in its
     * terminal FATAL state and every later poll returns no records without throwing. Kept, that
     * client would report the channel healthy while it consumes nothing.
     */
    @Test
    public void aClientEndedByTheBrokerIsNotReportedHealthyBeforeItIsRebuilt() throws Exception {
        for (Path path : new Path[] {Path.EMIT, Path.KEEP_ALIVE}) {
            Tick tick = tick(path, new GroupIdNotFoundException(GROUP_DELETED), "SASL_SSL", GroupProtocol.CONSUMER,
                    true, true);
            Assert.assertNull("the ended client is gone", tick.field("kafkaConsumer"));
            Assert.assertEquals(List.of(false), tick.tracing.published);

            List<String> next = new ArrayList<>();
            FailingKafkaConsumer rebuilt = runTickWith(tick, null, next);
            Assert.assertEquals("the ended client was not polled again", 1, tick.client.polls);
            Assert.assertEquals(1, rebuilt.polls);
            Assert.assertEquals("healthy only after a poll of the rebuilt client", List.of(false, true),
                    tick.tracing.published);
            Assert.assertEquals("the joined client ends the backoff", 0, tick.field("clientFailedAttempt"));
        }
    }

    private static final String GROUP_FULL = "The consumer group has reached its maximum capacity of 1 members.";

    @Test
    public void aRepeatedFatalGroupErrorBacksOffTheRebuild() throws Exception {
        Tick tick = tick(Path.EMIT, new GroupMaxSizeReachedException(GROUP_FULL), "SASL_SSL", GroupProtocol.CONSUMER,
                false);
        assertClientFailed(tick);

        // The first rebuild is immediate; its client fails too.
        List<String> again = new ArrayList<>();
        long before = System.currentTimeMillis();
        FailingKafkaConsumer second = runTickWith(tick, new GroupMaxSizeReachedException("full"), again);
        long after = System.currentTimeMillis();
        Assert.assertEquals("the first rebuild was polled", 1, second.polls);
        Assert.assertEquals("closed again", 1, second.closes);
        Assert.assertEquals(Boolean.FALSE, tick.field("initialized"));
        Assert.assertEquals(2, tick.field("clientFailedAttempt"));
        assertRebuildNotBefore(tick, before, after, 10_000L);
        Assert.assertEquals("throttled for 5 minutes", 0, count(again, "consumer.groupProtocol.clientFailed"));

        // Until then a tick builds and polls nothing, and reports nothing.
        assertNextTickDoesNotPoll(tick);
        Assert.assertEquals(List.of(false), tick.tracing.published);

        // Every further failure doubles the wait, up to 2 minutes.
        long[] waits = {20_000L, 40_000L, 80_000L, 120_000L, 120_000L};
        for (int i = 0; i < waits.length; i++) {
            tick.set("clientFailedRebuildNotBeforeMs", System.currentTimeMillis() - 1L);
            before = System.currentTimeMillis();
            FailingKafkaConsumer next = runTickWith(tick, new GroupMaxSizeReachedException("full"),
                    new ArrayList<>());
            after = System.currentTimeMillis();
            Assert.assertEquals(1, next.polls);
            Assert.assertEquals(3 + i, tick.field("clientFailedAttempt"));
            assertRebuildNotBefore(tick, before, after, waits[i]);
        }
        Assert.assertEquals(List.of(false), tick.tracing.published);

        // The throttled line names the attempt and the wait, and the rebuilds it left out.
        tick.set("lastClientFailedLogMs", System.currentTimeMillis() - 300_000L);
        tick.set("clientFailedRebuildNotBeforeMs", 0L);
        List<String> later = new ArrayList<>();
        runTickWith(tick, new GroupMaxSizeReachedException("full"), later);
        Matcher m = Pattern.compile("consumer\\.groupProtocol\\.clientFailed .* joinedOnce=false attempt=8 "
                + "nextRebuildInMs=(\\d+) rebuildsNotLogged=6 action='rebuilding the consumer once nextRebuildInMs "
                + "has passed; the consumer group protocol has not joined").matcher(String.join("\n", later));
        Assert.assertTrue(String.join("\n", later), m.find());
        long logged = Long.parseLong(m.group(1));
        Assert.assertTrue("logged wait " + logged, logged >= 120_000L && logged < 122_000L);
    }

    @Test
    public void theRebuildBackoffDoublesFromTenSecondsUpToTwoMinutes() {
        Assert.assertEquals("the first rebuild is immediate", 0L, CpiKafkaPlusConsumer.clientFailedRebuildDelayMs(1));
        long[] base = {10_000L, 20_000L, 40_000L, 80_000L, 120_000L, 120_000L};
        for (int i = 0; i < base.length; i++) {
            for (int sample = 0; sample < 50; sample++) {
                long delay = CpiKafkaPlusConsumer.clientFailedRebuildDelayMs(i + 2);
                Assert.assertTrue("attempt " + (i + 2) + ": " + delay, delay >= base[i] && delay < base[i] + 2_000L);
            }
        }
        long far = CpiKafkaPlusConsumer.clientFailedRebuildDelayMs(Integer.MAX_VALUE);
        Assert.assertTrue("capped: " + far, far >= 120_000L && far < 122_000L);
    }

    @Test
    public void aRebuiltClientIsHealthyOnlyOnceItHasJoined() throws Exception {
        Tick tick = tick(Path.EMIT, new GroupMaxSizeReachedException(GROUP_FULL), "SASL_SSL", GroupProtocol.CONSUMER,
                false);
        Assert.assertEquals(List.of(false), tick.tracing.published);

        // The rebuilt client has not joined: its polls return nothing before the error comes.
        FailingKafkaConsumer rebuilt = runTickWith(tick, null, new ArrayList<>());
        Assert.assertEquals(1, rebuilt.polls);
        Assert.assertEquals("not healthy before the join", List.of(false), tick.tracing.published);
        Assert.assertEquals(1, tick.field("clientFailedAttempt"));

        // It joins: the next poll reports the channel healthy and ends the backoff.
        tick.set("joinedOnce", true);
        runTick(tick, new ArrayList<>());
        Assert.assertEquals(List.of(false, true), tick.tracing.published);
        Assert.assertEquals(0, tick.field("clientFailedAttempt"));

        // A later failure starts over: rebuilt at once.
        tick.set("joinedOnce", false);
        FailingKafkaConsumer failing = runTickWith(tick, new GroupIdNotFoundException(GROUP_DELETED),
                new ArrayList<>());
        Assert.assertEquals(1, failing.closes);
        Assert.assertEquals(1, tick.field("clientFailedAttempt"));
        Assert.assertEquals(0L, tick.field("clientFailedRebuildNotBeforeMs"));
    }

    @Test
    public void aRestartEndsTheRebuildBackoff() throws Exception {
        Tick tick = tick(Path.EMIT, new GroupMaxSizeReachedException(GROUP_FULL), "PLAINTEXT", GroupProtocol.CONSUMER,
                false);
        runTickWith(tick, new GroupMaxSizeReachedException("full"), new ArrayList<>());
        Assert.assertEquals(2, tick.field("clientFailedAttempt"));
        Assert.assertNotEquals(0L, tick.field("clientFailedRebuildNotBeforeMs"));

        tick.consumer.doStop();
        tick.consumer.doStart();
        try {
            Assert.assertEquals(0, tick.field("clientFailedAttempt"));
            Assert.assertEquals(0L, tick.field("clientFailedRebuildNotBeforeMs"));
            Assert.assertEquals(Boolean.FALSE, tick.field("clientFailedRebuildLogSuppressed"));
            Assert.assertEquals(0L, tick.field("lastClientFailedLogMs"));
        } finally {
            tick.consumer.doStop();
        }
    }

    /** The rebuild waits {@code base} plus up to 2 s jitter from the failed tick. */
    private static void assertRebuildNotBefore(Tick tick, long before, long after, long base) throws Exception {
        long notBefore = (Long) tick.field("clientFailedRebuildNotBeforeMs");
        Assert.assertTrue("rebuild not before " + notBefore + ", tick " + before + ".." + after + ", base " + base,
                notBefore >= before + base && notBefore < after + base + 2_000L);
    }

    // --- a wakeup on stop is not a failure ---

    @Test
    public void aWakeupEndsTheEmitPollWithoutAFailure() throws Exception {
        Tick tick = tick(Path.EMIT, new WakeupException());

        assertSwallowed(tick);
        assertUntouched(tick);
        Assert.assertTrue(tick.tracing.published.isEmpty());
        assertLogged(tick, "INFO " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: received wakeup signal, stopping "
                + "poll loop");
        assertNotLogged(tick, "poll: FAILED");
    }

    @Test
    public void aWakeupEndsTheKeepAlivePollWithoutAFailure() throws Exception {
        Tick tick = tick(Path.KEEP_ALIVE, new WakeupException());

        assertSwallowed(tick);
        assertUntouched(tick);
        Assert.assertTrue(tick.tracing.published.isEmpty());
        assertLogged(tick, "INFO " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] keepAlivePoll: received wakeup signal");
    }

    // --- what each handler leaves behind ---

    private static void assertStoppedByErrorPolicy(Tick tick, String policyMessage) throws Exception {
        Throwable policyError = assertStopped(tick, policyMessage);
        assertLogged(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: NON-RETRYABLE failure state "
                + "active for topic='orders' group='g'. Polling remains stopped until operator intervention (fix "
                + "credentials/permissions/certificates and redeploy). policyErrorClass=java.lang.IllegalStateException "
                + "policyErrorMsg='" + policyError.getMessage() + "' topStack=");
    }

    private static void assertStoppedByClassSpace(Tick tick) throws Exception {
        assertStopped(tick, STOPPED_BY_CLASS_SPACE);
        int event = indexOf(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll.bundle-wiring-invalid "
                + "topic=orders groupId=g classSpace=");
        int reminder = indexOf(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: NON-RETRYABLE failure "
                + "state active for topic='orders' group='g'.");
        Assert.assertTrue(tick.log(), event >= 0 && reminder > event);
        Assert.assertTrue(tick.lines.get(event), tick.lines.get(event).contains("action='redeploy the integration flow'"));
    }

    /** Stopped by error policy: closed, reported, and nothing counted towards a reconnect. */
    private static Throwable assertStopped(Tick tick, String policyMessage) throws Exception {
        assertNoOtherBranch(tick);
        Assert.assertEquals(Boolean.TRUE, tick.field("stoppedByErrorPolicy"));
        Throwable policyError = (Throwable) tick.field("stoppedByError");
        Assert.assertTrue(String.valueOf(policyError), policyError instanceof IllegalStateException);
        Assert.assertEquals(policyMessage, policyError.getMessage());
        Assert.assertSame(tick.failure, policyError.getCause());
        assertClientClosed(tick);
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0L, tick.field("firstPollFailureMs"));
        Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
        Assert.assertEquals(0, tick.field("fencedBackoffAttempt"));
        assertPublishedOnce(tick, policyError);
        return policyError;
    }

    /** Fenced: closed, reported, and a cooldown of 40 s plus up to 10 s jitter before the rebuild. */
    private static void assertFencedCooldown(Tick tick) throws Exception {
        assertNoOtherBranch(tick);
        Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
        Assert.assertNull(tick.field("stoppedByError"));
        assertClientClosed(tick);
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0L, tick.field("firstPollFailureMs"));
        Assert.assertEquals(1, tick.field("fencedBackoffAttempt"));
        long until = (Long) tick.field("fencedCooldownUntilMs");
        Assert.assertTrue("cooldown until " + until, until >= tick.startedMs + 40_000L
                && until < tick.endedMs + 50_000L);
        assertPublishedOnce(tick, tick.failure);

        String prefix = "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: FencedInstanceIdException for "
                + "topic='orders' group='g' (static member id conflict, KIP-345). Cooling down for ";
        int line = indexOf(tick, prefix);
        Assert.assertTrue(tick.log(), line >= 0);
        String text = tick.lines.get(line);
        Matcher m = Pattern.compile("Cooling down for (\\d+)ms \\(attempt=1\\) before rebuilding the consumer, "
                + "instead of rebuilding immediately, so the stale broker-side session has time to expire\\. "
                + "exMsg='" + Pattern.quote(tick.failure.getMessage()) + "'$").matcher(text);
        Assert.assertTrue(text, m.find());
        long cooldownMs = Long.parseLong(m.group(1));
        Assert.assertTrue(text, cooldownMs >= 40_000L && cooldownMs < 50_000L);
    }

    /**
     * Fell back: closed for a prompt rebuild, no cooldown and nothing counted. Expected on every start
     * against such a broker, so neither a failed poll line nor a connection error.
     */
    private static void assertFellBack(Tick tick) throws Exception {
        assertNoOtherBranch(tick);
        Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
        assertClientClosed(tick);
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0L, tick.field("firstPollFailureMs"));
        Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
        Assert.assertEquals(0, tick.field("fencedBackoffAttempt"));
        Assert.assertEquals(Collections.emptyList(), tick.tracing.published);
        assertNotLogged(tick, "poll: FAILED");
    }

    /** The broker ended the client: closed for a rebuild on the next tick, reported, nothing counted. */
    private static void assertClientFailed(Tick tick) throws Exception {
        assertNoOtherBranch(tick);
        Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
        assertClientClosed(tick);
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0L, tick.field("firstPollFailureMs"));
        Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
        Assert.assertEquals(0, tick.field("fencedBackoffAttempt"));
        Assert.assertEquals(1, tick.field("clientFailedAttempt"));
        Assert.assertEquals("the first rebuild is immediate", 0L, tick.field("clientFailedRebuildNotBeforeMs"));
        assertPublishedOnce(tick, tick.failure);
        Assert.assertEquals(1, count(tick.lines, "consumer.groupProtocol.clientFailed"));
    }

    /** A static-member conflict under the consumer protocol: 50 s plus up to 10 s jitter. */
    private static void assertConsumerCooldown(Tick tick, String exceptionName) throws Exception {
        assertNoOtherBranch(tick);
        assertClientClosed(tick);
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(1, tick.field("fencedBackoffAttempt"));
        long until = (Long) tick.field("fencedCooldownUntilMs");
        Assert.assertTrue("cooldown until " + until, until >= tick.startedMs + 50_000L
                && until < tick.endedMs + 60_000L);
        assertPublishedOnce(tick, tick.failure);
        int line = indexOf(tick, "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: " + exceptionName
                + " for topic='orders' group='g' (static member id conflict, KIP-345). Cooling down for ");
        Assert.assertTrue(tick.log(), line >= 0);
        Matcher m = Pattern.compile("Cooling down for (\\d+)ms \\(attempt=1\\)").matcher(tick.lines.get(line));
        Assert.assertTrue(tick.lines.get(line), m.find());
        long cooldownMs = Long.parseLong(m.group(1));
        Assert.assertTrue(tick.lines.get(line), cooldownMs >= 50_000L && cooldownMs < 60_000L);
    }

    /**
     * The keep-alive poll's "anything else" branch did not run as well. The emit poll's would show
     * in the reconnect counters, which the callers of this check expect at zero.
     */
    private static void assertNoOtherBranch(Tick tick) {
        assertNotLogged(tick, "keepAlivePoll: best-effort poll failed");
        assertNotLogged(tick, "keepalive poll failed during auto-pause");
    }

    private static void assertClientClosed(Tick tick) throws Exception {
        Assert.assertEquals(Boolean.FALSE, tick.field("initialized"));
        Assert.assertEquals(1, tick.client.closes);
        Assert.assertNull(tick.field("kafkaConsumer"));
    }

    private static void assertClientKept(Tick tick) throws Exception {
        Assert.assertEquals(Boolean.TRUE, tick.field("initialized"));
        Assert.assertEquals(0, tick.client.closes);
        Assert.assertSame(tick.client, tick.field("kafkaConsumer"));
    }

    /** No handler ran: nothing stopped, nothing counted, the client kept. */
    private static void assertUntouched(Tick tick) throws Exception {
        Assert.assertEquals(Boolean.FALSE, tick.field("stoppedByErrorPolicy"));
        Assert.assertEquals(0L, tick.field("fencedCooldownUntilMs"));
        Assert.assertEquals(0, tick.field("fencedBackoffAttempt"));
        Assert.assertEquals(0, tick.field("consecutivePollFailures"));
        Assert.assertEquals(0L, tick.field("firstPollFailureMs"));
        assertClientKept(tick);
    }

    private static void assertSwallowed(Tick tick) {
        Assert.assertNull(String.valueOf(tick.thrown), tick.thrown);
        Assert.assertEquals(0, tick.returned);
    }

    private static void assertPublishedOnce(Tick tick, Throwable error) {
        Assert.assertEquals(1, tick.tracing.published.size());
        Assert.assertEquals(Boolean.FALSE, tick.tracing.published.get(0));
        Assert.assertSame(error, tick.tracing.errors.get(0));
    }

    /** The emit poll logs the failure before the handler's own line. */
    private static void assertFailedLineFirst(Tick tick, String handlerLine) {
        int failed = indexOf(tick, failedLine(tick.failure));
        int handled = -1;
        for (int i = 0; i < tick.lines.size(); i++) {
            if (tick.lines.get(i).contains(handlerLine)) {
                handled = i;
                break;
            }
        }
        Assert.assertTrue(tick.log(), failed >= 0 && handled > failed);
    }

    /** The handler's state holds on the next tick: it returns without polling a fresh client. */
    private void assertNextTickDoesNotPoll(Tick tick) throws Exception {
        FailingKafkaConsumer next = client(new IllegalStateException("must not be polled"));
        tick.set("kafkaConsumer", next);
        tick.set("initialized", true);
        Assert.assertEquals(0, tick.consumer.poll());
        Assert.assertEquals(0, next.polls);
    }

    // --- one tick ---

    private Tick tick(Path path, Throwable failure) throws Exception {
        return tick(path, failure, "SASL_SSL");
    }

    private Tick tick(Path path, Throwable failure, String securityProtocol) throws Exception {
        return tick(path, failure, securityProtocol, null, false);
    }

    /**
     * Runs one scheduler tick of a fresh, initialised consumer whose Kafka client fails its poll.
     *
     * @param protocol   the group protocol forced before the tick; {@code null} leaves the consumer
     *                   without a selector, which is Classic
     * @param joinedOnce whether the client has already joined its group
     */
    private Tick tick(Path path, Throwable failure, String securityProtocol, GroupProtocol protocol,
            boolean joinedOnce) throws Exception {
        return tick(path, failure, securityProtocol, protocol, joinedOnce, false);
    }

    /** @param failOnce the client fails its first poll only and returns no records afterwards */
    private Tick tick(Path path, Throwable failure, String securityProtocol, GroupProtocol protocol,
            boolean joinedOnce, boolean failOnce) throws Exception {
        CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint("cpi-kafka-plus:orders"
                + "?bootstrapServers=localhost:9092&groupId=g&pollingIntervalSeconds=600"
                + "&securityProtocol=" + securityProtocol
                + (path == Path.AUTO_PAUSE
                        ? "&autoPauseEnabled=true&autoPauseErrorThreshold=1&autoPauseCooldownSeconds=60" : ""));
        CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, exchange -> { });
        if (protocol != null) {
            consumer.useGroupProtocolForTest(protocol);
        }
        Tick tick = new Tick(consumer, client(failure, failOnce), new RecordingTracingHelper(endpoint), failure);
        tick.set("joinedOnce", joinedOnce);
        tick.set("kafkaConsumer", tick.client);
        tick.set("initialized", true);
        tick.set("tracingHelper", tick.tracing);
        if (path == Path.KEEP_ALIVE) {
            // The last emit cycle just ended, so the next one is not due for pollingIntervalSeconds.
            tick.set("lastEmitTimeMs", System.currentTimeMillis());
        }
        if (path == Path.AUTO_PAUSE) {
            // Paused by the failures of an earlier poll; its own status report is not this tick's.
            ConsumerCircuitBreaker circuitBreaker = new ConsumerCircuitBreaker(endpoint,
                    new RecordingTracingHelper(endpoint));
            Assert.assertTrue(circuitBreaker.recordFailure());
            tick.set("circuitBreaker", circuitBreaker);
        }

        tick.startedMs = System.currentTimeMillis();
        runTick(tick, tick.lines);
        tick.endedMs = System.currentTimeMillis();
        Assert.assertEquals("the tick must have polled the client once", 1, tick.client.polls);
        return tick;
    }

    /**
     * Runs one scheduler tick of the tick's consumer, keeps what it returned or threw, and adds the
     * lines it logged to {@code lines}.
     */
    private static void runTick(Tick tick, List<String> lines) throws Exception {
        tick.returned = -1;
        tick.thrown = null;
        lines.addAll(capture(() -> {
            try {
                tick.returned = tick.consumer.poll();
            } catch (Throwable t) {
                tick.thrown = t;
            }
        }));
    }

    /**
     * Runs a further tick of the tick's consumer with a new, initialised client that fails its poll
     * with {@code failure} (none: returns no records), as the rebuild after a reconnect or a fallback
     * would.
     */
    private FailingKafkaConsumer runTickWith(Tick tick, Throwable failure, List<String> lines) throws Exception {
        FailingKafkaConsumer next = client(failure);
        tick.set("kafkaConsumer", next);
        tick.set("initialized", true);
        runTick(tick, lines);
        return next;
    }

    /** The lines the current thread logged while {@code action} ran. */
    private static List<String> capture(ThrowingRunnable action) throws Exception {
        PrintStream original = System.err;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, "UTF-8"));
        try {
            action.run();
        } finally {
            System.setErr(original);
        }
        // Kafka clients left behind by other tests keep logging on their own threads.
        List<String> lines = new ArrayList<>();
        String own = "[" + Thread.currentThread().getName() + "] ";
        for (String line : new String(captured.toByteArray(), StandardCharsets.UTF_8).split("\\R")) {
            if (line.startsWith(own)) {
                lines.add(line.substring(own.length()));
            }
        }
        return lines;
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static int count(List<String> lines, String text) {
        int n = 0;
        for (String line : lines) {
            if (line.contains(text)) {
                n++;
            }
        }
        return n;
    }

    private FailingKafkaConsumer client(Throwable failure) {
        return client(failure, false);
    }

    private FailingKafkaConsumer client(Throwable failure, boolean failOnce) {
        FailingKafkaConsumer client = new FailingKafkaConsumer(failure, failOnce);
        clients.add(client);
        return client;
    }

    private static String failedLine(Throwable failure) {
        Throwable cause = failure.getCause();
        return "ERROR " + CONSUMER + " - [CPI-KAFKA-PLUS-DIAG] poll: FAILED topic='orders' group='g' exClass="
                + failure.getClass().getName() + " exMsg='" + failure.getMessage() + "' causeClass="
                + (cause != null ? cause.getClass().getName() : "null") + " causeMsg='"
                + (cause != null ? cause.getMessage() : "null") + "' topStack=";
    }

    private static int indexOf(Tick tick, String linePrefix) {
        return indexOf(tick.lines, linePrefix);
    }

    private static int indexOf(List<String> lines, String linePrefix) {
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).startsWith(linePrefix)) {
                return i;
            }
        }
        return -1;
    }

    private static void assertLogged(Tick tick, String linePrefix) {
        Assert.assertTrue("missing: " + linePrefix + "\nin:\n" + tick.log(), indexOf(tick, linePrefix) >= 0);
    }

    private static void assertNotLogged(Tick tick, String text) {
        for (String line : tick.lines) {
            Assert.assertFalse("unexpected: " + text + "\nin:\n" + tick.log(), line.contains(text));
        }
    }

    private static final class Tick {
        final CpiKafkaPlusConsumer consumer;
        final FailingKafkaConsumer client;
        final RecordingTracingHelper tracing;
        final Throwable failure;
        final List<String> lines = new ArrayList<>();
        long startedMs;
        long endedMs;
        int returned = -1;
        Throwable thrown;

        Tick(CpiKafkaPlusConsumer consumer, FailingKafkaConsumer client, RecordingTracingHelper tracing,
                Throwable failure) {
            this.consumer = consumer;
            this.client = client;
            this.tracing = tracing;
            this.failure = failure;
        }

        Object field(String name) throws Exception {
            Field f = CpiKafkaPlusConsumer.class.getDeclaredField(name);
            f.setAccessible(true);
            return f.get(consumer);
        }

        void set(String name, Object value) throws Exception {
            Field f = CpiKafkaPlusConsumer.class.getDeclaredField(name);
            f.setAccessible(true);
            f.set(consumer, value);
        }

        String log() {
            return String.join("\n", lines);
        }
    }

    /**
     * A Kafka client that never reaches a broker: {@code poll()} throws the given failure (always, or
     * on the first poll only; none: never) and otherwise returns no records, and {@code close()} is
     * only counted, so the test still sees which handler closed it. The client itself is released
     * after the test.
     */
    private static final class FailingKafkaConsumer extends KafkaConsumer<byte[], byte[]> {
        private final Throwable failure;
        private final boolean failOnce;
        int polls;
        int closes;

        FailingKafkaConsumer(Throwable failure, boolean failOnce) {
            super(config(), new ByteArrayDeserializer(), new ByteArrayDeserializer());
            this.failure = failure;
            this.failOnce = failOnce;
        }

        private static Properties config() {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
            return props;
        }

        @Override
        public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
            polls++;
            if (failure == null || (failOnce && polls > 1)) {
                return ConsumerRecords.empty();
            }
            if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            throw new AssertionError("poll() can only throw unchecked failures", failure);
        }

        @Override
        public void close(Duration timeout) {
            closes++;
        }

        void release() {
            super.close(Duration.ZERO);
        }
    }

    /** Records the connection status the consumer publishes to the CPI monitor. */
    private static final class RecordingTracingHelper extends AdapterTracingHelper {
        final List<Boolean> published = new ArrayList<>();
        final List<Throwable> errors = new ArrayList<>();

        RecordingTracingHelper(CpiKafkaPlusEndpoint endpoint) {
            super(endpoint);
        }

        @Override
        public void publishConnectionStatus(boolean success, Throwable error) {
            published.add(success);
            errors.add(error);
        }
    }
}
