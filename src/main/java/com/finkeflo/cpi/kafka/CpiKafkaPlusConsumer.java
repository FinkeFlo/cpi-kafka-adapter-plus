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

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.camel.CamelExchangeException;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.support.ScheduledPollConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CpiKafkaPlusConsumer extends ScheduledPollConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(CpiKafkaPlusConsumer.class);
    private static final int MAX_CONSECUTIVE_POLL_FAILURES = 5;
    private static final long MAX_POLL_FAILURE_DURATION_MS = 60_000L;
    private static final long STOPPED_BY_ERROR_REMINDER_INTERVAL_MS = 60_000L;
    /**
     * Base cooldown before rebuilding the consumer after a {@link FencedInstanceIdException}
     * (KIP-345 static membership conflict). Chosen as {@code SESSION_TIMEOUT_MS_CONFIG} (30s) plus
     * a safety margin, so the broker has almost certainly already expired the stale static member
     * registration by the time we rejoin with the same {@code group.instance.id} — rejoining
     * sooner just collides with that same still-registered session again (see doc/PR notes on
     * issue #146: rebuilds every ~15-20s instead of once).
     */
    private static final long FENCED_COOLDOWN_BASE_MS = 40_000L;
    /**
     * Base cooldown of the same conflict under {@link GroupProtocol#CONSUMER}: there the broker owns
     * the session, and its default {@code group.consumer.session.timeout.ms} is 45s; plus 5s margin.
     */
    private static final long CONSUMER_FENCED_COOLDOWN_BASE_MS = 50_000L;
    /**
     * Upper bound for the exponential backoff below, in case the conflicting member never goes
     * away (e.g. two long-lived deployments racing for the same instance id). Capped at 2 minutes
     * instead of, say, 5: every fencing incident observed in production so far self-healed after a
     * single cooldown cycle, so this cap is only a worst-case guard, not the expected path — it
     * should stay short enough that a genuine stuck topic does not stall much longer than that.
     */
    private static final long FENCED_COOLDOWN_MAX_MS = 120_000L;
    /** Randomised +/- spread added to the cooldown so multiple fenced consumers on the same node don't retry in lockstep. */
    private static final long FENCED_COOLDOWN_JITTER_MS = 10_000L;
    /** Minimum gap between two {@code consumer.groupProtocol.stranded} lines. */
    private static final long STRANDED_LOG_INTERVAL_MS = 300_000L;
    /** Minimum gap between two {@code consumer.groupProtocol.clientFailed} lines. */
    private static final long CLIENT_FAILED_LOG_INTERVAL_MS = 300_000L;
    /**
     * Wait before the second rebuild of a client the broker ended for good (#326). The first rebuild
     * is immediate, so a deleted group heals within seconds; a cause that persists (for example a
     * group at {@code group.consumer.max.size}) doubles the wait from here on every further failure.
     */
    static final long CLIENT_FAILED_BACKOFF_BASE_MS = 10_000L;
    /** Upper bound of that wait, as for the static-member cooldown. */
    static final long CLIENT_FAILED_BACKOFF_MAX_MS = 120_000L;
    /** Random spread added to that wait, so channels that failed together do not rebuild in lockstep. */
    static final long CLIENT_FAILED_BACKOFF_JITTER_MS = 2_000L;
    static final int SESSION_TIMEOUT_MS = 30_000;
    // A pending Classic join needs another poll well within the session timeout (#325).
    private static final long KEEP_ALIVE_INTERVAL_SECONDS = SESSION_TIMEOUT_MS / 3 / 1000L;
    /** Longest scheduler delay before #325; init failures keep being logged at that cadence. */
    private static final long INIT_FAILURE_LOG_INTERVAL_MAX_SECONDS = 60L;
    /** Poll-Timeout des Keep-Alive-Polls — kurz, treibt nur den Coordinator-Roundtrip. */
    private static final long KEEP_ALIVE_POLL_TIMEOUT_MS = 1000L;
    /** Minimum gap between two WARN lines for a keep-alive poll that keeps failing during an auto-pause. */
    private static final long AUTO_PAUSE_KEEP_ALIVE_WARN_INTERVAL_MS = 60_000L;
    /**
     * Upper bound (ms) doStop() waits for the in-flight poll() to return before closing the
     * KafkaConsumer. A wakeup() normally makes poll() return almost instantly; this cap only
     * matters if the poll thread is mid-processing a large batch (which must finish for
     * at-least-once commit anyway).
     */
    private static final long POLL_DRAIN_TIMEOUT_MS = 15_000L;

    /**
     * Minimum gap between two emit-cycle heartbeat lines. Chosen so a silent consumer is still
     * noticeable within a few minutes while the line can no longer dominate the tenant log.
     */
    private static final long HEARTBEAT_INTERVAL_MS = 300_000L;

    private final CpiKafkaPlusEndpoint endpoint;
    // Volatile: written by the poll thread, read by doStop() on another thread (#176).
    private volatile KafkaConsumer<byte[], byte[]> kafkaConsumer;
    private volatile Thread pollThread;
    private long lastPollStartedMs;
    private final RebalanceHealthMonitor rebalanceHealth = new RebalanceHealthMonitor();
    private int consecutivePollFailures = 0;
    private long firstPollFailureMs = 0L;
    /** 0 = not in a fenced-instance cooldown; otherwise the epoch ms until which poll() is skipped. */
    private long fencedCooldownUntilMs = 0L;
    /** Number of consecutive fenced-instance incidents since the last successful poll, for exponential backoff. */
    private int fencedBackoffAttempt = 0;
    private volatile boolean initialized = false;
    private RegistryValueDeserializer registryDeserializer;
    private AdapterTracingHelper tracingHelper;
    private JsonSchemaValidator jsonSchemaValidator;
    private volatile DlqProducerHelper dlqHelper;
    private volatile boolean shutdownRequested = false;
    private int consecutiveInitFailures = 0;
    private long lastInitFailureLogMs = 0L;
    private boolean initFailureLogSuppressed;
    /** Zeitpunkt des letzten Emit-Zyklus (ms). 0 = noch nie emittiert. */
    private long lastEmitTimeMs = 0L;
    /**
     * Throttle state for the emit-cycle heartbeat. The heartbeat is logged at ERROR because only
     * ERROR reaches the CPI tenant trace file, but it fires once per poll cycle. Unthrottled it
     * accounted for the entire log volume this adapter writes into a shared tenant while carrying
     * no information beyond "still alive". 0 = not yet logged.
     */
    private long lastHeartbeatMs = 0L;
    private boolean lastHeartbeatInitialized = false;
    /** When a failed keep-alive poll during an auto-pause was last logged at WARN. 0 = not yet logged. */
    private long lastAutoPauseKeepAliveWarnMs = 0L;
    private volatile ConsumerCircuitBreaker circuitBreaker;
    private volatile RecordProcessor recordProcessor;
    /** Delays the retry of partitions blocked at a record that has to be retried (#187). */
    private PartitionBackoff retryBackoff;
    /** Partitions this consumer paused for {@link #retryBackoff}, so only those are resumed. */
    private final Set<TopicPartition> backoffPaused = new HashSet<>();

    /** Upper bound of the retry backoff, the same cap as the in-place DLQ retries. */
    private static final long MAX_RETRY_BACKOFF_MS = 300_000L;
    private volatile boolean stoppedByErrorPolicy = false;
    private volatile Throwable stoppedByError;
    private volatile long lastStoppedByErrorReminderMs = 0L;
    /**
     * Last CPI connection/consumption status published for this consumer. Drives transition-based
     * reporting so the monitor is neither stuck nor spammed:
     * <ul>
     *   <li>OK is published only when a {@code kafkaConsumer.poll()} returns without throwing —
     *       only then is the broker reachable AND the SASL auth + group/topic authorization
     *       accepted (an unauthorized consumer throws {@code GroupAuthorizationException}/
     *       {@code TopicAuthorizationException} out of poll()). Subscribing alone must NOT report
     *       OK: subscribe() is local and never contacts the broker.</li>
     *   <li>ERROR is published on the first failure (even from {@code UNKNOWN}, i.e. a consumer
     *       that never once connected) and then suppressed until the status changes again.</li>
     * </ul>
     */
    private enum ConnStatus { UNKNOWN, OK, ERROR }
    private volatile ConnStatus connStatus = ConnStatus.UNKNOWN;
    /**
     * Group protocol of the current start (#326), created in {@link #doStart()}. {@code null}
     * before the first start counts as {@link GroupProtocol#CLASSIC}. Volatile: replaced on the
     * start thread, read by the poll thread.
     */
    private volatile GroupProtocolSelector protocolSelector;
    /**
     * Whether the current client has joined its group, with or without partitions. Reset by
     * {@link #createKafkaConsumer()}, set by the assignment callback; only a client that never
     * joined may fall back on a refused online upgrade (#326).
     */
    private volatile boolean joinedOnce;
    /** When {@code consumer.groupProtocol.stranded} was last logged. 0 = not yet logged. */
    private long lastStrandedLogMs = 0L;
    /** When {@code consumer.groupProtocol.clientFailed} was last logged. 0 = not yet logged. */
    private long lastClientFailedLogMs = 0L;
    /** Rebuilds after a failed client since the last {@code consumer.groupProtocol.clientFailed} line. */
    private int clientFailedRebuildsNotLogged = 0;
    /**
     * Clients the broker ended for good since a rebuilt client last joined and polled. 0 = none:
     * {@link #reportConnectionHealthy()} reports as usual.
     */
    private int clientFailedAttempt = 0;
    /** 0 = no wait; otherwise the epoch ms before which no client is rebuilt after such a failure. */
    private long clientFailedRebuildNotBeforeMs = 0L;
    /** The rebuild follows a {@code clientFailed} line that was throttled: its {@code selected} line is too. */
    private boolean clientFailedRebuildLogSuppressed;

    private final RecordProcessor.ConsumerCallback consumerCallback = new RecordProcessor.ConsumerCallback() {
        @Override
        public void processExchange(Exchange exchange) throws Exception {
            getProcessor().process(exchange);
            if (exchange.getException() != null) {
                throw exchange.getException();
            }
            // A route whose exception was consumed by an error handler looks completely
            // successful here — see isHandledFailure(). Treat it as an error so the offset is
            // not committed and the record is redelivered instead of silently dropped.
            if (isHandledFailure(exchange)) {
                Exception handledFailure = buildHandledFailureException(exchange);
                LOG.error("[CPI-KAFKA-PLUS-DIAG] processExchange: route failure was handled "
                                + "internally (getException()==null, FAILURE_HANDLED=true) — refusing to "
                                + "commit the offset. failureRouteId={} failureEndpoint={} causeClass={} "
                                + "causeMsg='{}' topStack={}",
                        exchange.getProperty(Exchange.FAILURE_ROUTE_ID),
                        exchange.getProperty(Exchange.FAILURE_ENDPOINT),
                        handledFailure.getCause() != null
                                ? handledFailure.getCause().getClass().getName() : "null",
                        handledFailure.getCause() != null
                                ? handledFailure.getCause().getMessage() : "null",
                        describeTopStack(handledFailure.getCause(), 6));
                throw handledFailure;
            }
        }

        @Override
        public void handleException(String message, Exchange exchange, Exception e) {
            // f2: Call traceError for consumer failures before delegating to the exception handler
            java.util.Map<String, String> context = new java.util.LinkedHashMap<>();
            context.put("topic", endpoint.getEffectiveTopic());
            context.put("groupId", endpoint.getGroupId());
            context.put("message", message);
            tracingHelper.traceError(exchange, e, context, true);

            // f1/f4/f5: Report failure with structured fields and attachment
            // Derive error code from the exception using the central taxonomy
            String errorCode = CpiKafkaPlusErrorCode.fromThrowable(e).code();
            tracingHelper.reportFailure(exchange, e, errorCode, context, true);

            getExceptionHandler().handleException(message, exchange, e);
        }

        @Override
        public void handleReportedException(String message, Exchange exchange, Exception e) {
            getExceptionHandler().handleException(message, exchange, e);
        }

        @Override
        public Exchange createExchange() {
            return endpoint.createExchange();
        }

        @Override
        public boolean isStopRequested() {
            // A graceful shutdown first suspends the consumer and waits for the exchanges in flight,
            // and only then stops it and interrupts this thread. Starting no further record while
            // suspended lets that wait end with the record in flight (#242).
            return shutdownRequested || CpiKafkaPlusConsumer.this.isSuspendingOrSuspended();
        }
    };

    public CpiKafkaPlusConsumer(CpiKafkaPlusEndpoint endpoint, Processor processor) {
        super(endpoint, processor);
        this.endpoint = endpoint;
    }

    /**
     * The bridge between {@link RecordProcessor} and the Camel route. Package-private so unit
     * tests can drive it against a real route without needing a Kafka broker (the
     * {@link RecordProcessor} that normally holds it is only built in {@link #ensureInitialized()}).
     */
    RecordProcessor.ConsumerCallback getConsumerCallback() {
        return consumerCallback;
    }

    @Override
    protected void doStart() throws Exception {
        try {
            doStartInternal();
        } catch (Exception e) {
            // Previously the only lines in the adapter carrying a second, competing
            // marker — and among the most valuable ones there are.
            AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.start.failed")
                    .with("topic", endpoint.getEffectiveTopic())
                    .with("bootstrapServers", endpoint.getBootstrapServers())
                    .with("securityProtocol", endpoint.getSecurityProtocol()), e);
            throw e;
        }
    }

    private void doStartInternal() throws Exception {
        shutdownRequested = false;
        stoppedByErrorPolicy = false;
        stoppedByError = null;
        lastStoppedByErrorReminderMs = 0L;
        lastEmitTimeMs = 0L;
        protocolSelector = new GroupProtocolSelector(initialGroupProtocol(endpoint));
        lastStrandedLogMs = 0L;
        lastClientFailedLogMs = 0L;
        clientFailedRebuildsNotLogged = 0;
        clientFailedAttempt = 0;
        clientFailedRebuildNotBeforeMs = 0L;
        clientFailedRebuildLogSuppressed = false;

        // Fail-fast: validate shared configuration (Schema Registry, JSON Schema, SASL)
        endpoint.validateConfiguration();
        SenderConfigValidator.validate(endpoint);
        SecurityConfigHelper.requireAliases(endpoint,
                endpoint.isSchemaRegistryEnabled() && endpoint.isAvroValueDeserialization());

        super.doStart();
        BundleClassWarmup.ensureStarted(CpiKafkaPlusConsumer.class, "consumer.start");
        LOG.error("[CPI-KAFKA-PLUS-DIAG] doStart called — Consumer for topic='{}' group='{}' {}",
                endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                OsgiBundleInfo.describeClassSpace(CpiKafkaPlusConsumer.class));
        LOG.info("Starting CPI Kafka Plus Consumer for topic '{}' with group '{}' (lazy init — Kafka resources created on first poll)",
                endpoint.getEffectiveTopic(), endpoint.getGroupId());

        tracingHelper = new AdapterTracingHelper(endpoint);
    }

    @Override
    protected void doStop() throws Exception {
        LOG.info("Stopping CPI Kafka Plus Consumer for topic '{}'", endpoint.getEffectiveTopic());
        shutdownRequested = true;

        // Step 1: Signal any in-flight poll() to return via WakeupException.
        //         The poll thread must exit the poll loop before we can safely close
        //         the KafkaConsumer (KafkaConsumer is NOT thread-safe).
        if (kafkaConsumer != null) {
            try {
                kafkaConsumer.wakeup();
            } catch (Exception e) {
                LOG.debug("[CPI-KAFKA-PLUS-DIAG] doStop: wakeup threw (consumer may already be closed): {}",
                        e.getMessage());
            }
        }

        // Step 2: Stop the Camel scheduler FIRST — awaits in-flight poll() invocations
        //         to return, so the KafkaConsumer is no longer in use afterwards.
        //         Previously super.doStop() was called LAST, causing close() below to
        //         race with the active poll thread.
        super.doStop();

        // Step 2b: super.doStop() cancels the scheduler task with an interrupt but does NOT
        //          guarantee the in-flight poll() has fully returned (the scheduler may run on a
        //          shared executor that is not awaited). A KafkaConsumer is not safe for
        //          multi-threaded access — it must be closed by (or after) the same thread that
        //          polled it. So we wait, bounded, until Camel reports polling has ceased
        //          (the volatile is reset in doRun's finally, even on WakeupException/interrupt),
        //          which means the poll thread has released the KafkaConsumer. Only then is the
        //          close() below safe. In the normal case wakeup() makes poll() return almost
        //          immediately, so this adds no measurable shutdown latency.
        waitForPollingToStop(POLL_DRAIN_TIMEOUT_MS);

        // Step 3: Close the KafkaConsumer on a thread that now has exclusive access.
        //         Timeout 15s allows the client to flush any pending commit.
        //         A static member (group.instance.id set, see buildConsumerProperties) does not
        //         leave its group for good on close, so a member that rejoins with the same id
        //         gets its partitions back without a rebalance (KIP-345); only a dynamic member
        //         leaves the group here (#193). Under the classic protocol it sends no LeaveGroup
        //         (kafka-clients 4.4.0, AbstractCoordinator.shouldSendLeaveGroupRequest) and the
        //         broker keeps its partitions until session.timeout.ms (30 s) has passed. Under
        //         the consumer protocol it sends a temporary leave (heartbeat with member epoch
        //         -2, ConsumerMembershipManager.leaveGroupEpoch) and the broker keeps it
        //         registered until group.consumer.session.timeout.ms (default 45 s) has passed.
        if (kafkaConsumer != null) {
            final KafkaConsumer<byte[], byte[]> consumerRef = kafkaConsumer;
            try {
                BundleBackedClassLoader.runWithBundleClassLoader(getClass(),
                        () -> consumerRef.close(Duration.ofSeconds(15)));
            } catch (Throwable t) {
                // Throwable, not Exception: close() loads classes lazily (CloseOptions, …). If this
                // revision's class space was purged by an adapter update in the meantime, that is
                // a NoClassDefFoundError — the member cannot leave the group and will expire after
                // session.timeout.ms. Do not let it abort the remaining cleanup (issue #148).
                logConsumerCloseFailure("doStop", t);
            } finally {
                kafkaConsumer = null;
            }
        }

        // Step 4: Close helpers AFTER the consumer is closed — the poll thread's
        //         RecordProcessor may have held references to these up to now.
        if (dlqHelper != null) {
            try {
                dlqHelper.close();
            } catch (Exception e) {
                LOG.warn("[CPI-KAFKA-PLUS-DIAG] doStop: error closing DLQ helper: {}", e.getMessage());
            }
            dlqHelper = null;
        }
        if (registryDeserializer != null) {
            try {
                registryDeserializer.close();
            } catch (Exception e) {
                LOG.warn("[CPI-KAFKA-PLUS-DIAG] doStop: error closing Avro helper: {}", e.getMessage());
            }
            registryDeserializer = null;
        }

        // Step 5: Reset state.
        initialized = false;
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
        consecutiveInitFailures = 0;
        stoppedByErrorPolicy = false;
        stoppedByError = null;
        lastStoppedByErrorReminderMs = 0L;
        lastEmitTimeMs = 0L;
        if (circuitBreaker != null) {
            circuitBreaker.reset();
            circuitBreaker = null;
        }
        jsonSchemaValidator = null;
        recordProcessor = null;
        retryBackoff = null;
        backoffPaused.clear();

        // Step 6: Signal tracing after everything is cleaned up. Reset the transition guard so a
        // later restart re-reports OK on its first successful poll.
        if (tracingHelper != null) {
            connStatus = ConnStatus.UNKNOWN;
            tracingHelper.publishConnectionStatus(false, null);
        }
    }

    /**
     * Waits, bounded by {@code timeoutMs}, until the Camel scheduler reports that no poll() is in
     * flight. Because a {@link KafkaConsumer} is not safe for multi-threaded access, doStop() must
     * not close it while the poll thread is still inside poll()/commit. Camel resets its internal
     * {@code polling} flag in doRun()'s finally block (even when poll() exits via WakeupException
     * or interrupt), so {@link #isPolling()} turning {@code false} means the poll thread has
     * released the consumer.
     */
    void waitForPollingToStop(long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (isPolling() && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(20L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (isPolling()) {
            Thread thread = pollThread;
            AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.stop.pollStillRunning")
                    .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                    .with("timeoutMs", timeoutMs).with("interrupted", Thread.currentThread().isInterrupted())
                    .with("thread", thread == null ? null : thread.getName())
                    .with("stack", pollStack(thread))
                    .with("consequence", "closing the consumer may race with the running poll"));
        }
    }

    private static String pollStack(Thread thread) {
        if (thread == null) {
            return "unavailable";
        }
        try {
            StackTraceElement[] frames = thread.getStackTrace();
            return Arrays.toString(Arrays.copyOf(frames, Math.min(8, frames.length)));
        } catch (SecurityException denied) {
            return "unavailable";
        }
    }

    /**
     * Lazily initialize all Kafka resources (consumer, Avro helper, JSON Schema validator, DLQ helper)
     * on the first poll rather than at route start. The adapter does not request a CPI cluster lock,
     * so every worker node that runs the route creates its own consumer and the group protocol
     * spreads the partitions across them.
     */
    private void ensureInitialized() {
        if (initialized) {
            return;
        }

        LOG.info("[CPI-KAFKA-PLUS-DIAG] ensureInitialized: creating Kafka resources for topic='{}' group='{}'",
                endpoint.getEffectiveTopic(), endpoint.getGroupId());

        if (!createKafkaConsumer()) {
            return;
        }
        if (!createConsumerHelpers()) {
            return;
        }

        consecutiveInitFailures = 0;
        if (circuitBreaker == null) {
            circuitBreaker = new ConsumerCircuitBreaker(endpoint, tracingHelper);
        }
        recordProcessor = new RecordProcessor(endpoint, tracingHelper,
                jsonSchemaValidator, dlqHelper, registryDeserializer, consumerCallback,
                new OffsetCommitTracker());
        // A fresh consumer starts unpaused, so the backoff state starts over with it.
        retryBackoff = new PartitionBackoff(
                Math.max(1, endpoint.getRetryDelaySeconds()) * 1000L, MAX_RETRY_BACKOFF_MS);
        backoffPaused.clear();
        initialized = true;
        // NOTE: do NOT publish OK here. subscribe() is local/lazy and proves nothing about broker
        // reachability or group/topic authorization. OK is reported only after the first poll()
        // returns without throwing — see reportConnectionHealthy().
        LOG.info("[CPI-KAFKA-PLUS-DIAG] ensureInitialized: Consumer READY for topic='{}' group='{}'",
                endpoint.getEffectiveTopic(), endpoint.getGroupId());
    }

    /** @return true if the KafkaConsumer was created and subscribed successfully */
    private boolean createKafkaConsumer() {
        joinedOnce = false;
        try {
            // Same node-killing failure mode as on the producer side: a plaintext protocol against
            // a TLS-only broker makes Kafka allocate the broker's TLS alert as a 352 MB frame.
            TlsListenerProbe.assertNoTlsListener(endpoint.getBootstrapServers(),
                    endpoint.getSecurityProtocol());
            Properties props = buildConsumerProperties();
            LOG.debug("[CPI-KAFKA-PLUS-DIAG] ensureInitialized: consumer properties built, security={}, sasl={}, credentialAlias='{}'",
                    endpoint.getSecurityProtocol(), endpoint.getSaslMechanism(), endpoint.getCredentialAlias());
            boolean selectedLogSuppressed = initFailureLogSuppressed || clientFailedRebuildLogSuppressed;
            clientFailedRebuildLogSuppressed = false;
            if (!selectedLogSuppressed) {
                String groupInstanceId = props.getProperty(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
                AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.groupProtocol.selected")
                        .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                        .with("groupProtocol", currentGroupProtocol().configValue())
                        .with("groupInstanceId", groupInstanceId != null ? groupInstanceId : "none"));
            }
            kafkaConsumer = BundleBackedClassLoader.withBundleClassLoader(getClass(),
                    () -> new KafkaConsumer<>(props,
                            new ByteArrayDeserializer(), new ByteArrayDeserializer()));
            List<String> topics = parseTopics(endpoint.getEffectiveTopic());
            // NOTE: the rebalance listener emits [CPI-KAFKA-PLUS-DIAG] log lines at ERROR level
            //       whenever partitions are assigned/revoked/lost. The CPI tenant trace log
            //       only persists ERROR; using the listener is the only practical way to
            //       observe Kafka group dynamics from inside a deployed adapter (Issue #45).
            //       The commit hook additionally commits pending offsets while partitions are
            //       still owned (revoke) or drops them when lost, so a processed batch's offset
            //       is never left behind the processed position (phantom lag, Issue #49). The
            //       hook reads recordProcessor lazily — it is only invoked during poll(), by
            //       which time recordProcessor is initialized.
            RebalanceLogger.RebalanceCommitHook commitHook = rebalanceCommitHook();
            RebalanceLogger rebalanceListener = new RebalanceLogger(
                    endpoint.getGroupId(), endpoint.getEffectiveTopic(), commitHook);
            kafkaConsumer.subscribe(topics, rebalanceListener);
            lastPollStartedMs = 0L;
            rebalanceHealth.bind(kafkaConsumer, props.getProperty(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
            LOG.debug("[CPI-KAFKA-PLUS-DIAG] ensureInitialized: KafkaConsumer created and subscribed to {} topic(s): {}",
                    topics.size(), topics);
            return true;
        } catch (Throwable e) {
            logInitFailure("KafkaConsumer", e);
            closeConsumerQuietly();
            return false;
        }
    }

    /**
     * The rebalance hook of {@link #createKafkaConsumer()}: commits or drops pending offsets on a
     * revoke or loss, and records that the client joined its group on an assignment, also an empty
     * one. Package-private for tests.
     */
    RebalanceLogger.RebalanceCommitHook rebalanceCommitHook() {
        return new RebalanceLogger.RebalanceCommitHook() {
            @Override
            public void onRevoked(java.util.Collection<TopicPartition> partitions) {
                forgetBackoff(partitions);
                if (recordProcessor != null && kafkaConsumer != null) {
                    recordProcessor.commitOnRevoke(
                            offsets -> kafkaConsumer.commitSync(
                                    offsets, RecordProcessor.REVOKE_COMMIT_TIMEOUT),
                            partitions);
                }
            }

            @Override
            public void onLost(java.util.Collection<TopicPartition> partitions) {
                forgetBackoff(partitions);
                if (recordProcessor != null) {
                    recordProcessor.dropLost(partitions);
                }
            }

            @Override
            public void onAssigned(java.util.Collection<TopicPartition> partitions) {
                joinedOnce = true;
            }
        };
    }

    /** @return true if all helpers (Avro, JSON Schema, DLQ) were created successfully */
    private boolean createConsumerHelpers() {
        try {
            // A reconnect runs this again. Like the DLQ helper below, the Avro helper survives it:
            // its schema-by-ID cache stays valid (IDs are immutable), and the replaced one was never
            // closed.
            if (endpoint.isSchemaRegistryEnabled()
                    && endpoint.isAvroValueDeserialization() && registryDeserializer == null) {
                registryDeserializer = BundleBackedClassLoader.withBundleClassLoader(getClass(),
                        () -> new RegistryValueDeserializer(endpoint));
            }
            if (endpoint.isJsonSchemaValidation()) {
                jsonSchemaValidator = new JsonSchemaValidator(endpoint.getJsonSchema());
                LOG.info("JSON Schema validation enabled for incoming messages");
            }
            // A reconnect runs this again. The DLQ helper survives it — it rebuilds its own producer
            // when that breaks — because replacing it leaked the old producer's network thread,
            // metadata connection and JMX registration on every reconnect (#171).
            if (endpoint.isDlqEnabled() && dlqHelper == null) {
                dlqHelper = new DlqProducerHelper(endpoint);
                LOG.info("DLQ enabled: failed records will be routed to topic '{}' after {} retries",
                        endpoint.getDlqTopic(), endpoint.getDlqMaxRetries());
            }
            return true;
        } catch (Throwable e) {
            logInitFailure("helpers", e);
            if (registryDeserializer != null) {
                try { registryDeserializer.close(); } catch (Exception ignored) { }
                registryDeserializer = null;
            }
            jsonSchemaValidator = null;
            if (dlqHelper != null) {
                try { dlqHelper.close(); } catch (Exception ignored) { }
                dlqHelper = null;
            }
            closeConsumerQuietly();
            return false;
        }
    }

    private void logInitFailure(String component, Throwable e) {
        consecutiveInitFailures++;
        if (initFailureLogSuppressed) {
            reportConnectionError(KafkaErrorHelper.wrapIfError(e));
            return;
        }
        lastInitFailureLogMs = System.currentTimeMillis();
        // The full cause chain and stack frames go into the message text, because the CPI tenant
        // trace appender discards the Throwable argument and keeps only the rendered message.
        AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.init.failed")
                .with("component", component)
                .with("consecutiveFailures", consecutiveInitFailures)
                .with("bootstrapServers", endpoint.getBootstrapServers())
                .with("securityProtocol", endpoint.getSecurityProtocol())
                .with("thread", Thread.currentThread().getName()), e);
        reportConnectionError(KafkaErrorHelper.wrapIfError(e));
    }

    @Override
    protected int poll() throws Exception {
        pollThread = Thread.currentThread();
        try {
            return pollOnce();
        } finally {
            pollThread = null;
        }
    }

    private int pollOnce() throws Exception {
        if (stoppedByErrorPolicy) {
            logStoppedByErrorReminderIfDue();
            return 0;
        }

        if (isFencedCooldownActive()) {
            return 0;
        }

        if (isClientFailedBackoffActive()) {
            return 0;
        }

        // Decided once per tick, so the lines of one init attempt appear or stay away together.
        initFailureLogSuppressed = consecutiveInitFailures > 0
                && System.currentTimeMillis() - lastInitFailureLogMs < initFailureLogIntervalMs(
                        endpoint.getPollingIntervalSeconds(), endpoint.isStreamingMode());
        ensureInitialized();
        if (kafkaConsumer == null) {
            if (!initFailureLogSuppressed) {
                LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: kafkaConsumer is null (init failed), skipping poll");
            }
            return 0;
        }
        long now = System.currentTimeMillis();
        if (circuitBreaker != null
                && circuitBreaker.handlePausedState(kafkaConsumer, this::handleAutoPauseKeepAliveFailure)) {
            pollStarted(now);
            rebalanceHealth.sample(kafkaConsumer, endpoint, System.currentTimeMillis());
            return 0;
        }

        if (endpoint.isStreamingMode()) {
            // STREAMING: every scheduler tick is an emit cycle. The emit-interval decoupling
            // and keep-alive poll are bypassed — with a continuous ~1s cadence (greedy re-fires
            // immediately when records are returned) every poll() keeps the group alive anyway.
            // The return value (>0 = records processed) drives Camel's greedy re-poll.
            return runEmitCycle();
        }

        long pollingIntervalMs = endpoint.getPollingIntervalSeconds() * 1000L;
        if (isEmitDue(lastEmitTimeMs, System.currentTimeMillis(), pollingIntervalMs)) {
            int processed = runEmitCycle();
            // lastEmitTimeMs nur setzen, wenn der Consumer als Group-Member
            // gejoint ist (nicht-leere Zuordnung). Gibt der erste Emit-Poll 0
            // zurueck, weil die Group noch joint, bleibt der naechste Tick ein
            // Emit-Tick — sonst laege echte Daten bis zu pollingIntervalSeconds
            // unverarbeitet. Siehe Design-Spec Abschnitt 5.3.
            if (!kafkaConsumer.assignment().isEmpty()) {
                // bewusst nach runEmitCycle() neu gelesen: Emit-ENDE-Zeitpunkt
                // (der Drain-Zyklus kann lange laufen) -- nicht mit dem now aus
                // isEmitDue zusammenfassen.
                lastEmitTimeMs = System.currentTimeMillis();
            }
            return processed;
        }
        pollStarted(now);
        keepAlivePoll();
        rebalanceHealth.sample(kafkaConsumer, endpoint, System.currentTimeMillis());
        return 0;
    }

    void pollStarted(long now) {
        checkPollInterval(now, null);
        lastPollStartedMs = now;
    }

    private void checkPollInterval(long now, PollProgress progress) {
        long elapsed = now - lastPollStartedMs;
        if (lastPollStartedMs == 0L || elapsed <= maxPollIntervalMs()) {
            return;
        }
        AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.poll.intervalExceeded")
                .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                .with("elapsedMs", elapsed).with("maxPollIntervalMs", maxPollIntervalMs())
                .with("phase", progress == null ? "betweenPolls" : "processing")
                .withOptional("partitions", progress == null ? null : progress.partitions())
                .with("consequence", "partitions may be reassigned and records delivered again"));
        lastPollStartedMs = 0L; // Do not report a slow exchange again on the next tick.
    }

    /**
     * Drain is only active in SCHEDULED mode. In STREAMING, greedy scheduling already re-polls
     * immediately while records keep arriving, so the drain loop would only duplicate that
     * behaviour. The stored {@code drainEnabled} value survives the greyed-out UI field when an
     * existing iFlow switches to STREAMING, so it must be neutralised here — otherwise the
     * documented "ignored in STREAMING" contract would be violated.
     */
    static boolean isDrainActive(CpiKafkaPlusEndpoint endpoint) {
        return endpoint.isDrainEnabled() && !endpoint.isStreamingMode();
    }

    /**
     * Emits the "consumer is alive" heartbeat that operators rely on to tell a running consumer
     * from a stalled one.
     *
     * <p>The two branches are deliberately logged at different levels, because only one of them
     * reports something. A change of {@code initialized} is an event and goes to ERROR, the only
     * level the CPI tenant trace file receives — it is bounded, fires at startup and on each real
     * transition, and for a reconnect it is the corroborating record next to
     * {@code maybeReconnectAfterPollFailure()}'s own line.
     *
     * <p>The periodic tick goes to INFO, which the tenant appender drops. It proves only that the
     * scheduler called {@code poll()}, which is not a failure anyone investigates: an unreachable
     * broker, a rejected credential, a rebalance storm and a stalled partition each emit their own
     * ERROR already. The tick cannot even be absent when it matters — it keeps reporting "alive"
     * while a partition does not advance — so at ERROR it bought no evidence and cost roughly 288
     * lines per day and endpoint in a file shared with every other integration flow on the tenant.
     * Unthrottled it was worse still: it produced every single line this adapter contributed,
     * while no actual failure was logged.
     *
     * <p>The throttle is applied regardless of level, so the INFO tick stays readable on local
     * runs. The full per-cycle detail remains at DEBUG.
     */
    private void logEmitCycleHeartbeat() {
        long now = System.currentTimeMillis();
        boolean stateChanged = lastHeartbeatMs == 0L || initialized != lastHeartbeatInitialized;
        long suppressedForMs = lastHeartbeatMs == 0L ? 0L : now - lastHeartbeatMs;
        if (stateChanged) {
            LOG.error("[CPI-KAFKA-PLUS-DIAG] runEmitCycle: alive topic='{}' initialized={} reason=STATE_CHANGE sinceLastHeartbeatMs={}",
                    endpoint.getEffectiveTopic(), initialized, suppressedForMs);
            lastHeartbeatMs = now;
            lastHeartbeatInitialized = initialized;
        } else if (suppressedForMs >= HEARTBEAT_INTERVAL_MS) {
            LOG.info("[CPI-KAFKA-PLUS-DIAG] runEmitCycle: alive topic='{}' initialized={} reason=INTERVAL sinceLastHeartbeatMs={}",
                    endpoint.getEffectiveTopic(), initialized, suppressedForMs);
            lastHeartbeatMs = now;
        } else if (LOG.isDebugEnabled()) {
            LOG.debug("[CPI-KAFKA-PLUS-DIAG] runEmitCycle: emit cycle started for topic='{}' initialized={}",
                    endpoint.getEffectiveTopic(), initialized);
        }
    }

    private int runEmitCycle() throws Exception {
        logEmitCycleHeartbeat();
        boolean isBatchComplete = "BATCH_COMPLETE".equalsIgnoreCase(endpoint.getCommitStrategy());
        // Re-commit any offsets whose commit was skipped in a previous cycle because a
        // rebalance was in progress. By now poll() (in the previous keepalive/emit call) has
        // driven the rebalance to completion, so the commit should succeed. Prevents the
        // committed offset from lagging behind the processed position (phantom lag, Issue #49).
        if (isBatchComplete && recordProcessor != null) {
            recordProcessor.recommitPending(kafkaConsumer);
        }
        applyRetryBackoff();
        // Drain is inert in STREAMING mode — see isDrainActive().
        boolean drainEnabled = isDrainActive(endpoint);
        int totalProcessed = 0;
        int totalRecordsFetched = 0;
        int drainCycle = 0;
        long drainStartTime = System.currentTimeMillis();

        while (!shutdownRequested) {
            drainCycle++;

            // Kafka's max.poll.interval.ms runs from the poll() call (#192).
            long pollStartedMs = System.currentTimeMillis();
            pollStarted(pollStartedMs);
            ConsumerRecords<byte[], byte[]> records = pollKafkaRecords();
            if (records == null) {
                break; // wakeup received
            }

            consecutivePollFailures = 0;
            firstPollFailureMs = 0L;

            if (records.isEmpty()) {
                if (drainCycle == 1) {
                    LOG.debug("[CPI-KAFKA-PLUS-DIAG] poll: 0 records from topic='{}' group='{}' timeout={}ms",
                            endpoint.getEffectiveTopic(), endpoint.getGroupId(), endpoint.getBatchTimeout());
                }
                break;
            }

            int recordCount = records.count();

            int minBacklog = endpoint.getMinBacklogToDrain();
            if (drainEnabled && drainCycle > 1 && minBacklog > 0 && recordCount < minBacklog) {
                seekBackToFirstOffsets(records);
                LOG.debug("[CPI-KAFKA-PLUS-DIAG] drain: extra-cycle poll returned {} records (< minBacklogToDrain {}), "
                        + "seeking back, skipping process, stopping drain",
                        recordCount, minBacklog);
                break;
            }

            totalRecordsFetched += recordCount;

            LOG.debug("[CPI-KAFKA-PLUS-DIAG] poll: drainCycle={} records={} totalFetched={} from topic='{}' group='{}'",
                    drainCycle, recordCount, totalRecordsFetched, endpoint.getEffectiveTopic(), endpoint.getGroupId());

            PollProgress progress = new PollProgress(records, pollStartedMs, pollTimeLimitMs());
            try {
                // TODO [tech-debt] SPLIT_EXCHANGES is kept here for backward compatibility with existing
                //   iFlow channel configs that stored this value before the 1.2.0 metadata removed it
                //   from the UI dropdown. Once we are confident no production iFlows still carry the old
                //   value (e.g. after a major version bump or a migration guide has been shipped), this
                //   condition can be simplified: batchMode + batchOutputFormat != SPLIT_EXCHANGES
                //   becomes just batchMode (and SPLIT_EXCHANGES becomes unreachable dead code).
                if (endpoint.isBatchMode() && !"SPLIT_EXCHANGES".equalsIgnoreCase(endpoint.getBatchOutputFormat())) {
                    totalProcessed += recordProcessor.processBatchRecords(kafkaConsumer, records, isBatchComplete,
                            progress);
                } else {
                    totalProcessed += recordProcessor.processSingleRecords(kafkaConsumer, records, isBatchComplete,
                            progress);
                }
            } catch (Throwable t) {
                LOG.error("[CPI-KAFKA-PLUS-DIAG] processRecords: FAILED topic='{}' group='{}' exClass={} exMsg='{}' topStack={}",
                        endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                        t.getClass().getName(), t.getMessage(), describeTopStack(t, 6));
                // The record it escaped from is retried, never skipped with the rest of the poll.
                progress.blockCurrent();
                settlePoll(progress);
                if (circuitBreaker != null && circuitBreaker.recordFailure()) {
                    break; // auto-pause triggered
                }
                if (t instanceof Exception) {
                    throw (Exception) t;
                }
                throw new RuntimeException("Non-Exception Throwable from processRecords: " + t.getClass().getName(), t);
            }
            settlePoll(progress);

            // Route failures are handled inside the record processor, so they are counted from the
            // poll's outcome rather than from exceptions (#182).
            if (circuitBreaker != null) {
                if (progress.successes() > 0) {
                    circuitBreaker.recordSuccess();
                }
                if (circuitBreaker.recordFailures(progress.failuresSinceLastSuccess())) {
                    break; // auto-pause triggered
                }
            }
            if (progress.isStopped() || !progress.rewindPositions().isEmpty()) {
                break; // re-polling now would only fetch what was just rewound
            }

            if (!drainEnabled) {
                break;
            }
            if (minBacklog > 0 && recordCount < minBacklog) {
                LOG.debug("[CPI-KAFKA-PLUS-DIAG] drain: records ({}) below minBacklogToDrain ({}), stopping drain",
                        recordCount, minBacklog);
                break;
            }
        }

        if (drainCycle > 1) {
            long elapsedMs = System.currentTimeMillis() - drainStartTime;
            LOG.info("[CPI-KAFKA-PLUS-DIAG] drain complete: topic='{}' drainCycles={} totalRecords={} processed={} elapsedMs={}",
                    endpoint.getEffectiveTopic(), drainCycle, totalRecordsFetched, totalProcessed, elapsedMs);
        }

        return totalProcessed;
    }

    /**
     * Seeks each partition back to the smallest offset present in the polled records.
     * Used by the drain loop to "un-poll" records that should not be processed in the
     * current cycle (e.g. when fewer records than {@code minBacklogToDrain} were returned
     * on an extra drain cycle), and by the keep-alive poll. Without this, those records would be
     * skipped, because {@code consumer.position()} has already advanced past them.
     */
    private void seekBackToFirstOffsets(ConsumerRecords<byte[], byte[]> records) {
        try {
            BundleBackedClassLoader.runWithBundleClassLoader(getClass(),
                    () -> KeepAlive.seekToFirstOffsets(kafkaConsumer, records));
        } catch (RuntimeException e) {
            // A failed seek is logged per partition; this is anything else, and it leaves every
            // position past the records just polled (#244).
            AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.rewind.failed")
                    .with("topic", endpoint.getEffectiveTopic())
                    .with("partitions", records.partitions())
                    .with("consequence", "the positions stay past records that were not processed; "
                            + "the next commit can pass them"), e);
        }
    }

    /**
     * Rewinds every partition of a poll to its first unresolved record and starts the retry backoff
     * of partitions that are blocked at a record that has to be retried. A partition whose poll ran
     * out of time before the next retry of a record waits until that retry is due instead.
     */
    private void settlePoll(PollProgress progress) {
        checkPollInterval(System.currentTimeMillis(), progress);
        try {
            BundleBackedClassLoader.runWithBundleClassLoader(getClass(),
                    () -> recordProcessor.rewind(kafkaConsumer, progress));
        } catch (Exception e) {
            LOG.warn("[CPI-KAFKA-PLUS-DIAG] rewind failed: exClass={} exMsg='{}'",
                    e.getClass().getName(), e.getMessage());
        }
        // doStop() clears the backoff once its bounded wait for this thread is over; a poll that
        // outlives it has nothing left to pause.
        PartitionBackoff backoff = retryBackoff;
        if (backoff == null) {
            return;
        }
        long now = System.currentTimeMillis();
        Map<TopicPartition, Long> rewindPositions = progress.rewindPositions();
        for (TopicPartition tp : progress.partitions()) {
            Long blockedAt = progress.blockedOffset(tp);
            Long retryDueMs = progress.deferredUntil(tp);
            if (retryDueMs != null) {
                // Not a failure: the record's retries continue with a later poll (#192), which
                // logged consumer.retry.deferred already. The backoff only holds the partition back.
                backoff.deferUntil(tp, rewindPositions.getOrDefault(tp, blockedAt), retryDueMs);
                if (retryDueMs > now) {
                    pauseForBackoff(tp);
                }
            } else if (blockedAt != null) {
                // The partition resumes at its first open record, which can lie before the record that
                // blocked it, e.g. a failed batch in front of a record whose DLQ write failed (#244).
                Long resumeAt = rewindPositions.getOrDefault(tp, blockedAt);
                long delayMs = backoff.blocked(tp, resumeAt, now);
                pauseForBackoff(tp);
                AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.partition.retry")
                        .with("topic", tp.topic())
                        .with("partition", tp.partition())
                        .with("offset", resumeAt)
                        .withOptional("blockedAt", blockedAt.equals(resumeAt) ? null : blockedAt)
                        .with("retryInMs", delayMs)
                        .with("consequence", "nothing at or after this offset is committed until it succeeds"));
            } else if (progress.commitOffset(tp) >= 0) {
                backoff.progressed(tp);
            }
        }
    }

    /**
     * Pauses the partitions that are still backing off and resumes those whose delay is over. Runs
     * before every emit poll, because the keep-alive poll and the end of an auto-pause resume the
     * whole assignment.
     */
    private void applyRetryBackoff() {
        if (retryBackoff == null) {
            return;
        }
        try {
            BundleBackedClassLoader.runWithBundleClassLoader(getClass(), () -> {
                Set<TopicPartition> assignment = kafkaConsumer.assignment();
                Set<TopicPartition> waiting = retryBackoff.waiting(System.currentTimeMillis());
                waiting.retainAll(assignment);
                Set<TopicPartition> resume = new HashSet<>(backoffPaused);
                resume.removeAll(waiting);
                resume.retainAll(assignment);
                if (!resume.isEmpty()) {
                    kafkaConsumer.resume(resume);
                    LOG.info("[CPI-KAFKA-PLUS-DIAG] retry backoff over, resuming {}", resume);
                }
                if (!waiting.isEmpty()) {
                    kafkaConsumer.pause(waiting);
                }
                backoffPaused.clear();
                backoffPaused.addAll(waiting);
            });
        } catch (Exception e) {
            LOG.warn("[CPI-KAFKA-PLUS-DIAG] applying the retry backoff failed: exClass={} exMsg='{}'",
                    e.getClass().getName(), e.getMessage());
        }
    }

    private void pauseForBackoff(TopicPartition tp) {
        try {
            BundleBackedClassLoader.runWithBundleClassLoader(getClass(),
                    () -> kafkaConsumer.pause(java.util.Collections.singleton(tp)));
            backoffPaused.add(tp);
        } catch (Exception e) {
            LOG.warn("[CPI-KAFKA-PLUS-DIAG] pausing {} for the retry backoff failed: {}", tp, e.getMessage());
        }
    }

    private void forgetBackoff(java.util.Collection<TopicPartition> partitions) {
        if (retryBackoff != null && partitions != null) {
            retryBackoff.forget(partitions);
            backoffPaused.removeAll(partitions);
        }
    }

    /**
     * Keep-Alive-Poll: treibt nur das Kafka-Group-Protokoll (Rebalance-Abschluss,
     * Heartbeat), ohne Records zu verarbeiten. Die Partitionen werden vor dem
     * poll() pausiert, damit poll() garantiert keine Records liefert und die
     * Consumer-Position sich nicht bewegt — danach wird die aktuelle Zuordnung
     * wieder resumed (resume auf nie-pausierten Partitionen ist ein No-op).
     *
     * <p>A failed keep-alive poll is handled like a failed emit poll, see
     * {@link #handleKeepAliveFailure}; any other {@link Exception} is only logged and does not
     * escalate into the circuit breaker, the next tick polls again.
     */
    private void keepAlivePoll() {
        try {
            BundleBackedClassLoader.runWithBundleClassLoader(getClass(), () -> {
                // Records einer mitten im poll() neu zugeteilten (daher nicht pausierten)
                // Partition werden zurueckgespult, damit der naechste Emit-Zyklus sie
                // liest. Keep-Alive committet nie.
                KeepAlive.pollPausedAndRewind(kafkaConsumer,
                        Duration.ofMillis(KEEP_ALIVE_POLL_TIMEOUT_MS), this::seekBackToFirstOffsets);
                kafkaConsumer.resume(kafkaConsumer.assignment());
            });
            // A keep-alive poll that returns without throwing is also a genuine broker round-trip.
            reportConnectionHealthy();
            LOG.debug("[CPI-KAFKA-PLUS-DIAG] keepAlivePoll: completed (group protocol driven, no records emitted)");
        } catch (WakeupException we) {
            LOG.info("[CPI-KAFKA-PLUS-DIAG] keepAlivePoll: received wakeup signal");
        } catch (Throwable t) {
            if (!handleKeepAliveFailure("keepAlivePoll", t)) {
                LOG.warn("[CPI-KAFKA-PLUS-DIAG] keepAlivePoll: best-effort poll failed: {}", t.getMessage());
            }
        }
    }

    /**
     * The keep-alive poll of the circuit breaker during an auto-pause. Any other {@link Exception}
     * is logged at WARN at most once per {@link #AUTO_PAUSE_KEEP_ALIVE_WARN_INTERVAL_MS}: in
     * STREAMING mode this poll runs about once per second for as long as the pause lasts.
     */
    private void handleAutoPauseKeepAliveFailure(Throwable failure) {
        if (handleKeepAliveFailure("autoPauseKeepAlivePoll", failure)) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastAutoPauseKeepAliveWarnMs < AUTO_PAUSE_KEEP_ALIVE_WARN_INTERVAL_MS) {
            LOG.debug("[CPI-KAFKA-PLUS-DIAG] poll: keepalive poll failed during auto-pause: {}", failure.getMessage());
            return;
        }
        lastAutoPauseKeepAliveWarnMs = now;
        LOG.warn("[CPI-KAFKA-PLUS-DIAG] poll: keepalive poll failed during auto-pause: {}", failure.getMessage());
    }

    /**
     * Runs the handler of the failure's {@link PollFailureClassifier} kind, the same for every poll.
     *
     * @return {@code false} for {@link PollFailureClassifier.Kind#OTHER}, which each poll handles its
     *         own way
     */
    private boolean handleClassifiedPollFailure(Throwable failure) {
        return handleClassifiedPollFailure(failure, classifyPollFailure(failure));
    }

    private PollFailureClassifier.Kind classifyPollFailure(Throwable failure) {
        return PollFailureClassifier.classify(failure, getClass(), currentGroupProtocol(), joinedOnce);
    }

    /** As {@link #handleClassifiedPollFailure(Throwable)}, for a failure already classified as {@code kind}. */
    private boolean handleClassifiedPollFailure(Throwable failure, PollFailureClassifier.Kind kind) {
        switch (kind) {
            case NON_RETRYABLE:
                handleNonRetryablePollFailure(failure);
                return true;
            case PROTOCOL_UNSUPPORTED:
                return handleProtocolFallback(failure);
            case FENCED:
                handleFencedInstanceIdFailure(failure);
                return true;
            case CLASS_SPACE_GONE:
                handleBundleWiringInvalidFailure(failure);
                return true;
            case CLIENT_FAILED:
                handleClientFailed(failure);
                return true;
            default:
                logStrandedIfDue(failure);
                return false;
        }
    }

    /**
     * The broker cannot take this consumer under {@link GroupProtocol#CONSUMER} (#326): switches to
     * {@link GroupProtocol#CLASSIC} for the rest of this start and closes the client, so that the
     * next tick rebuilds it with the Classic properties. No cooldown: nothing on the broker side has
     * to expire first. On a broker without KIP-848 this happens with every start, so it is no
     * failure: the fallback line is all it logs, and it reports no connection error; the first
     * successful Classic poll reports the connection.
     *
     * @return {@code false} if the protocol had already fallen back, so the failure takes the path
     *         of any other failure
     */
    private boolean handleProtocolFallback(Throwable failure) {
        GroupProtocolSelector selector = protocolSelector;
        Throwable cause = PollFailureClassifier.findProtocolUnsupportedCause(failure, GroupProtocol.CONSUMER, false);
        if (cause == null) {
            cause = failure;
        }
        String reason = cause instanceof UnsupportedVersionException
                ? "the cluster does not support the consumer group protocol (KIP-848)"
                : "the broker does not upgrade the classic group to the consumer group protocol";
        if (selector == null || !selector.fallBack(reason)) {
            return false;
        }
        AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.groupProtocol.fallback")
                .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                .with("reason", reason)
                .with("exception", cause.getClass().getName())
                .with("message", cause.getMessage()));
        initialized = false;
        closeConsumerQuietly();
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
        return true;
    }

    /**
     * Under {@link GroupProtocol#CONSUMER} the broker answered the group heartbeat with an error the
     * client cannot recover from ({@link PollFailureClassifier#findClientFailedCause}), for example
     * because the group was deleted (#326). kafka-clients throws it from one poll only; every later
     * poll of that client returns no records without throwing, so the channel would look healthy
     * and consume nothing. Closes the client, so that the next tick builds a new one that joins
     * again, and reports a connection error until the new client has joined and polled. The first
     * rebuild comes on the next tick; if the new client fails too, the rebuild after it waits
     * {@link #clientFailedRebuildDelayMs}, until a rebuilt client joins. The line is logged at most
     * every {@link #CLIENT_FAILED_LOG_INTERVAL_MS}, and so is the {@code selected} line of a rebuild.
     */
    private void handleClientFailed(Throwable failure) {
        Throwable cause = PollFailureClassifier.findClientFailedCause(failure, GroupProtocol.CONSUMER);
        if (cause == null) {
            cause = failure;
        }
        clientFailedAttempt++;
        long now = System.currentTimeMillis();
        long nextRebuildInMs = clientFailedRebuildDelayMs(clientFailedAttempt);
        clientFailedRebuildNotBeforeMs = nextRebuildInMs > 0 ? now + nextRebuildInMs : 0L;
        if (lastClientFailedLogMs == 0L || now - lastClientFailedLogMs >= CLIENT_FAILED_LOG_INTERVAL_MS) {
            String action = nextRebuildInMs > 0
                    ? "rebuilding the consumer once nextRebuildInMs has passed"
                    : "rebuilding the consumer on the next poll";
            AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.groupProtocol.clientFailed")
                    .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                    .with("exception", cause.getClass().getName())
                    .with("message", cause.getMessage())
                    .with("joinedOnce", joinedOnce)
                    .with("attempt", clientFailedAttempt)
                    .with("nextRebuildInMs", nextRebuildInMs)
                    .withOptional("rebuildsNotLogged", clientFailedRebuildsNotLogged > 0
                            ? clientFailedRebuildsNotLogged : null)
                    .with("action", joinedOnce
                            ? action
                            : action + "; the consumer group protocol has not joined the group yet, "
                                    + "Group Protocol = Classic forces this channel onto the classic protocol"));
            lastClientFailedLogMs = now;
            clientFailedRebuildsNotLogged = 0;
            clientFailedRebuildLogSuppressed = false;
        } else {
            clientFailedRebuildsNotLogged++;
            clientFailedRebuildLogSuppressed = true;
        }
        reportConnectionError(failure);
        initialized = false;
        closeConsumerQuietly();
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
    }

    /**
     * The wait before rebuilding a client after the {@code attempt}-th such failure in a row: none
     * for the first, then {@link #CLIENT_FAILED_BACKOFF_BASE_MS} doubling up to
     * {@link #CLIENT_FAILED_BACKOFF_MAX_MS}, plus up to {@link #CLIENT_FAILED_BACKOFF_JITTER_MS}.
     */
    static long clientFailedRebuildDelayMs(int attempt) {
        if (attempt <= 1) {
            return 0L;
        }
        long backoff = Math.min(CLIENT_FAILED_BACKOFF_BASE_MS * (1L << Math.min(attempt - 2, 10)),
                CLIENT_FAILED_BACKOFF_MAX_MS);
        return backoff + (long) (Math.random() * CLIENT_FAILED_BACKOFF_JITTER_MS);
    }

    /**
     * {@code true} while the rebuild after a failed client waits; also clears an elapsed wait, as
     * {@link #isFencedCooldownActive()} does.
     */
    private boolean isClientFailedBackoffActive() {
        if (clientFailedRebuildNotBeforeMs == 0L) {
            return false;
        }
        if (System.currentTimeMillis() < clientFailedRebuildNotBeforeMs) {
            return true;
        }
        LOG.info("[CPI-KAFKA-PLUS-DIAG] poll: client rebuild backoff elapsed, rebuilding for topic='{}' group='{}' "
                + "(attempt={})", endpoint.getEffectiveTopic(), endpoint.getGroupId(), clientFailedAttempt);
        clientFailedRebuildNotBeforeMs = 0L;
        return false;
    }

    /**
     * After a fallback the Classic member can be refused by a group that consumer-protocol members
     * still hold (a broker with {@code group.consumer.migration.policy} {@code disabled}). There is
     * no second switch: the failure takes the normal reconnect path, and this names the way out at
     * most every {@link #STRANDED_LOG_INTERVAL_MS}.
     */
    private void logStrandedIfDue(Throwable failure) {
        GroupProtocolSelector selector = protocolSelector;
        String fallbackReason = selector == null ? null : selector.fallbackReason();
        if (fallbackReason == null || !PollFailureClassifier.isInconsistentGroupProtocolFailure(failure)) {
            return;
        }
        long now = System.currentTimeMillis();
        if (lastStrandedLogMs != 0L && now - lastStrandedLogMs < STRANDED_LOG_INTERVAL_MS) {
            return;
        }
        lastStrandedLogMs = now;
        AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.groupProtocol.stranded")
                .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                .with("fallbackReason", fallbackReason)
                .with("message", failure.getMessage())
                .with("action", "redeploy the integration flow once the consumer-protocol members of the group "
                        + "are gone, or check the broker policy group.consumer.migration.policy"));
    }

    /**
     * Handles a failed keep-alive poll, between two emit cycles or during an auto-pause, by the same
     * {@link PollFailureClassifier} kinds as a failed emit poll. Rejected credentials, a fenced static
     * member and a replaced class space are dealt with even while no emit cycle runs, which in
     * SCHEDULED mode can be hours away (#243). An {@link Error} of no such kind is no best-effort
     * matter either: it counts towards a reconnect and escapes, as it does from the emit poll.
     *
     * @param poll names the poll in the log line and in the exception that escapes
     * @return {@code false} for any other {@link Exception}, which the caller only logs: a keep-alive
     *         poll is best-effort, and the next tick polls again
     */
    private boolean handleKeepAliveFailure(String poll, Throwable failure) {
        if (handleClassifiedPollFailure(failure)) {
            return true;
        }
        if (failure instanceof Exception) {
            return false;
        }
        LOG.error("[CPI-KAFKA-PLUS-DIAG] {}: FAILED topic='{}' group='{}' exClass={} exMsg='{}'"
                        + " causeClass={} causeMsg='{}' topStack={}",
                poll, endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                failure.getClass().getName(), failure.getMessage(),
                failure.getCause() != null ? failure.getCause().getClass().getName() : "null",
                failure.getCause() != null ? failure.getCause().getMessage() : "null",
                describeTopStack(failure, 6));
        reportConnectionError(failure);
        maybeReconnectAfterPollFailure();
        throw new RuntimeException("Non-Exception Throwable from " + poll + ": " + failure.getClass().getName(),
                failure);
    }

    /**
     * Publishes an OK connection/consumption status to CPI on the first successful poll, and again
     * on any later recovery. Idempotent while already OK, so a steadily-polling consumer does not
     * spam the integration-flow monitor. After the broker ended a client for good, only a poll of a
     * rebuilt client that has joined counts, and it ends the rebuild backoff.
     */
    private void reportConnectionHealthy() {
        if (clientFailedAttempt > 0) {
            if (!joinedOnce) {
                // A client rebuilt after the broker ended the last one is healthy once it has joined:
                // its first polls return no records before a persisting fatal error arrives (#326).
                return;
            }
            clientFailedAttempt = 0;
        }
        if (connStatus != ConnStatus.OK) {
            connStatus = ConnStatus.OK;
            tracingHelper.publishConnectionStatus(true, null);
            LOG.info("[CPI-KAFKA-PLUS-DIAG] connection: OK — poll succeeded for topic='{}' group='{}'",
                    endpoint.getEffectiveTopic(), endpoint.getGroupId());
        }
        fencedBackoffAttempt = 0;
    }

    /**
     * Publishes an ERROR connection/consumption status to CPI. Fires on the first failure (even
     * from the initial {@code UNKNOWN} state, i.e. a consumer that never connected) and is then
     * suppressed until the status changes again. {@code error} may be {@code null} (e.g. on stop).
     */
    private void reportConnectionError(Throwable error) {
        if (connStatus != ConnStatus.ERROR) {
            connStatus = ConnStatus.ERROR;
            tracingHelper.publishConnectionStatus(false, error);
        }
    }

    /**
     * Polls Kafka for records, handling WakeupException and poll failures with reconnect.
     *
     * @return the polled records, or null if a wakeup signal was received
     */
    private ConsumerRecords<byte[], byte[]> pollKafkaRecords() throws Exception {
        try {
            ConsumerRecords<byte[], byte[]> records = BundleBackedClassLoader.withBundleClassLoader(
                    getClass(), () -> kafkaConsumer.poll(Duration.ofMillis(endpoint.getBatchTimeout())));
            // A poll() that returns without throwing proves broker reachability + SASL auth +
            // group/topic authorization — the true "connected" signal (see reportConnectionHealthy()).
            reportConnectionHealthy();
            return records;
        } catch (WakeupException e) {
            LOG.info("[CPI-KAFKA-PLUS-DIAG] poll: received wakeup signal, stopping poll loop");
            return null;
        } catch (RecordDeserializationException rde) {
            LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: RecordDeserializationException topic='{}' group='{}'"
                            + " partition={} offset={} exClass={} exMsg='{}'"
                            + " causeClass={} causeMsg='{}' topStack={}",
                    endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                    rde.topicPartition(), rde.offset(),
                    rde.getClass().getName(), rde.getMessage(),
                    rde.getCause() != null ? rde.getCause().getClass().getName() : "null",
                    rde.getCause() != null ? rde.getCause().getMessage() : "null",
                    describeTopStack(rde, 6));

            if (dlqHelper != null) {
                try {
                    final TopicPartition tp = rde.topicPartition();
                    final long badOffset = rde.offset();
                    byte[] keyBytes = toByteArray(rde.keyBuffer());
                    byte[] valueBytes = toByteArray(rde.valueBuffer());
                    Headers originalHeaders = rde.headers();
                    long ts = rde.timestamp();
                    Throwable cause = rde.getCause() != null ? rde.getCause() : rde;

                    dlqHelper.sendDeserializationFailure(tp, badOffset,
                            keyBytes, valueBytes, originalHeaders, ts, cause);

                    BundleBackedClassLoader.withBundleClassLoader(getClass(), () -> {
                        kafkaConsumer.seek(tp, badOffset + 1L);
                        return null;
                    });

                    LOG.info("[CPI-KAFKA-PLUS-DIAG] poison-pill: routed to DLQ and advanced past offset={} on {}",
                            badOffset, tp);

                    consecutivePollFailures = 0;
                    firstPollFailureMs = 0L;
                    return ConsumerRecords.empty();
                } catch (Exception dlqError) {
                    LOG.error("[CPI-KAFKA-PLUS-DIAG] poison-pill: DLQ routing FAILED, falling back to reconnect: exClass={} exMsg='{}'",
                            dlqError.getClass().getName(), dlqError.getMessage(), dlqError);
                }
            }

            reportConnectionError(rde);
            maybeReconnectAfterPollFailure();
            throw rde;
        } catch (Throwable t) {
            // Classified before anything is logged: a fallback to Classic is expected on every start
            // against a broker without KIP-848 and logs only its own line (#326).
            PollFailureClassifier.Kind kind = classifyPollFailure(t);
            if (kind != PollFailureClassifier.Kind.PROTOCOL_UNSUPPORTED || !handleProtocolFallback(t)) {
                LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: FAILED topic='{}' group='{}' exClass={} exMsg='{}'"
                                + " causeClass={} causeMsg='{}' topStack={}",
                        endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                        t.getClass().getName(), t.getMessage(),
                        t.getCause() != null ? t.getCause().getClass().getName() : "null",
                        t.getCause() != null ? t.getCause().getMessage() : "null",
                        describeTopStack(t, 6));
                // A fallback that did not happen leaves a failure like any other.
                if (kind == PollFailureClassifier.Kind.PROTOCOL_UNSUPPORTED
                        || !handleClassifiedPollFailure(t, kind)) {
                    // A client without TLS against a TLS-only listener never gets far enough to see a
                    // handshake error — the broker just drops it, so the poll only ever times out. Name
                    // the most likely cause instead of leaving the operator with a bare timeout.
                    String hint = KafkaErrorHelper.tlsMismatchHint(endpoint.getSecurityProtocol());
                    if (hint != null) {
                        LOG.warn("[CPI-KAFKA-PLUS-DIAG] poll: {}", hint);
                    }
                    reportConnectionError(t);
                    maybeReconnectAfterPollFailure();
                }
            }
            if (t instanceof Exception) {
                throw (Exception) t;
            }
            throw new RuntimeException("Non-Exception Throwable from poll: " + t.getClass().getName(), t);
        } finally {
            rebalanceHealth.sample(kafkaConsumer, endpoint, System.currentTimeMillis());
        }
    }

    /**
     * Returns {@code true} when the route failed but its exception was consumed by an error
     * handler, leaving {@link Exchange#getException()} at {@code null}.
     *
     * <p>This is the state CPI leaves behind when an exception subprocess — or an Error End
     * event in a called sub-iFlow — swallows the error: the record was never delivered, yet
     * nothing on the exchange looks failed, so the adapter committed the offset and dropped the
     * message silently (issue #110).
     *
     * <p>Note that {@link Exchange#isFailed()} cannot detect this: in Camel it is defined as
     * {@code getException() != null} and reads the very same field, so it is always {@code false}
     * once the exception has been cleared (it does not even cover {@code setRollbackOnly(true)}).
     *
     * <p>Keyed on {@code FAILURE_HANDLED} and deliberately NOT on {@code EXCEPTION_CAUGHT} alone:
     * {@code onException(...).continued(true)} also clears the exception and sets
     * {@code EXCEPTION_CAUGHT}, but it resumes the original route so the record IS processed to
     * completion. Those offsets must still be committed, otherwise every deliberately-ignored
     * error would turn into an endless redelivery.
     *
     * <p>Package-private and static for direct unit tests.
     */
    static boolean isHandledFailure(Exchange exchange) {
        return Boolean.TRUE.equals(exchange.getProperty(Exchange.FAILURE_HANDLED, Boolean.class));
    }

    /**
     * Builds the exception that blocks the offset commit for a silently handled route failure.
     * The original cause from {@code EXCEPTION_CAUGHT} is chained when Camel preserved it, so the
     * DLQ record and the MPL entry still show the real root cause instead of a synthetic message.
     *
     * <p>Deliberately not a transient exception type: a swallowed sub-iFlow error is
     * deterministic and would fail identically on retry, so
     * {@link KafkaErrorHelper#isTransientForRedelivery} classifies it as permanent (unless the
     * chained cause is itself transient) and (with the default
     * {@code retryOnlyTransientErrors=true}) it goes straight to the DLQ instead of burning
     * {@code dlqMaxRetries} attempts.
     *
     * <p>Package-private and static for direct unit tests.
     */
    static Exception buildHandledFailureException(Exchange exchange) {
        Throwable cause = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Throwable.class);
        String message = "Route reported success but its failure was handled internally "
                + "(Exchange.FAILURE_HANDLED=true, exception cleared) — most likely an exception "
                + "subprocess or an Error End event in a called sub-iFlow swallowed the error. "
                + "Refusing to commit the Kafka offset so the record is redelivered or routed to "
                + "the DLQ instead of being silently dropped.";
        return cause != null
                ? new CamelExchangeException(message, exchange, cause)
                : new CamelExchangeException(message, exchange);
    }

    /**
     * Builds a clear operator-facing error that explains why the consumer will not retry until
     * the integration flow is restarted with fixed credentials, permissions, or certificates.
     */
    static IllegalStateException buildStoppedByErrorPolicyException(String topic, String groupId, Throwable failure) {
        Throwable effectiveCause = PollFailureClassifier.findNonRetryablePollFailureCause(failure);
        if (effectiveCause == null) {
            effectiveCause = failure;
        }
        String message = "Non-retryable Kafka consumer poll failure detected for topic='" + topic
                + "' group='" + groupId + "' (" + effectiveCause.getClass().getSimpleName() + "). "
                + "Polling has been stopped by error policy. Fix credentials, permissions, or certificates "
                + "and redeploy the integration flow to resume consumption.";
        return new IllegalStateException(message, failure);
    }

    private void handleNonRetryablePollFailure(Throwable failure) {
        IllegalStateException policyError = buildStoppedByErrorPolicyException(
                endpoint.getEffectiveTopic(), endpoint.getGroupId(), failure);
        stoppedByErrorPolicy = true;
        stoppedByError = policyError;
        initialized = false;
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
        closeConsumerQuietly();
        connStatus = ConnStatus.ERROR;
        tracingHelper.publishConnectionStatus(false, policyError);
        lastStoppedByErrorReminderMs = 0L;
        logStoppedByErrorReminderIfDue();
    }

    /**
     * {@code true} while a fenced-instance cooldown is active; also clears an expired cooldown so
     * callers only need to check the return value.
     */
    private boolean isFencedCooldownActive() {
        if (fencedCooldownUntilMs == 0L) {
            return false;
        }
        if (System.currentTimeMillis() < fencedCooldownUntilMs) {
            return true;
        }
        LOG.info("[CPI-KAFKA-PLUS-DIAG] poll: fenced-instance cooldown elapsed, resuming for topic='{}' group='{}'",
                endpoint.getEffectiveTopic(), endpoint.getGroupId());
        fencedCooldownUntilMs = 0L;
        return false;
    }

    /**
     * Handles a {@link FencedInstanceIdException}, and the other static-member conflicts of
     * {@link PollFailureClassifier#findFencedCause}, with a dedicated cooldown instead of the
     * generic {@link #maybeReconnectAfterPollFailure()} path. Rebuilding immediately with the same
     * {@code group.instance.id} usually collides with the still-registered stale session again
     * (broker only drops it after {@code session.timeout.ms}), producing a rebuild storm every
     * ~15-20s. Waiting out {@link #fencedCooldownBaseMs} first lets that stale session expire,
     * so the rejoin actually succeeds. Repeated fencing backs off exponentially up to
     * {@link #FENCED_COOLDOWN_MAX_MS}; a successful poll (see {@link #reportConnectionHealthy()})
     * resets the backoff.
     */
    private void handleFencedInstanceIdFailure(Throwable failure) {
        GroupProtocol protocol = currentGroupProtocol();
        Throwable cause = PollFailureClassifier.findFencedCause(failure, protocol);
        long baseCooldown = Math.min(
                fencedCooldownBaseMs(protocol) * (1L << Math.min(fencedBackoffAttempt, 10)),
                FENCED_COOLDOWN_MAX_MS);
        long jitter = (long) (Math.random() * FENCED_COOLDOWN_JITTER_MS);
        long cooldownMs = baseCooldown + jitter;
        fencedCooldownUntilMs = System.currentTimeMillis() + cooldownMs;
        fencedBackoffAttempt++;

        LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: {} for topic='{}' group='{}' "
                        + "(static member id conflict, KIP-345). Cooling down for {}ms (attempt={}) before "
                        + "rebuilding the consumer, instead of rebuilding immediately, so the stale broker-side "
                        + "session has time to expire. exMsg='{}'",
                (cause != null ? cause : failure).getClass().getSimpleName(),
                endpoint.getEffectiveTopic(), endpoint.getGroupId(), cooldownMs, fencedBackoffAttempt,
                failure.getMessage());

        reportConnectionError(failure);
        initialized = false;
        closeConsumerQuietly();
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
    }

    /**
     * The base of the static-member cooldown: the session the broker still holds for the old
     * member has to expire first, and its timeout depends on the protocol.
     */
    static long fencedCooldownBaseMs(GroupProtocol protocol) {
        return protocol == GroupProtocol.CONSUMER ? CONSUMER_FENCED_COOLDOWN_BASE_MS : FENCED_COOLDOWN_BASE_MS;
    }

    /**
     * The route's class loader belongs to a bundle revision that CPI purged when a newer adapter
     * version was deployed. Nothing that runs inside this revision can repair that: rebuilding
     * the KafkaConsumer or restarting the Camel route re-uses the very same dead class space and
     * fails again on the next cold class load (verified on a DEV tenant: restart loop every ~6 s
     * until the iFlow was redeployed, issue #148). So stop polling, say so once and clearly, and
     * leave the fix — redeploying the iFlow, which wires it to the new revision — to the operator.
     */
    private void handleBundleWiringInvalidFailure(Throwable failure) {
        IllegalStateException policyError = new IllegalStateException(
                "The adapter bundle was updated while this integration flow was running; the class space of "
                + "this route (topic='" + endpoint.getEffectiveTopic() + "' group='" + endpoint.getGroupId()
                + "') is gone and cannot be recovered from inside the adapter. Polling has been stopped. "
                + "Redeploy the integration flow to bind it to the new adapter version.", failure);
        AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("poll.bundle-wiring-invalid")
                .with("topic", endpoint.getEffectiveTopic())
                .with("groupId", endpoint.getGroupId())
                .with("classSpace", OsgiBundleInfo.describeClassSpace(getClass()))
                .with("action", "redeploy the integration flow"), failure);
        stoppedByErrorPolicy = true;
        stoppedByError = policyError;
        initialized = false;
        consecutivePollFailures = 0;
        firstPollFailureMs = 0L;
        closeConsumerQuietly();
        connStatus = ConnStatus.ERROR;
        tracingHelper.publishConnectionStatus(false, policyError);
        lastStoppedByErrorReminderMs = 0L;
        logStoppedByErrorReminderIfDue();
    }

    private void logStoppedByErrorReminderIfDue() {
        if (!stoppedByErrorPolicy) {
            return;
        }
        long now = System.currentTimeMillis();
        if (lastStoppedByErrorReminderMs != 0L
                && (now - lastStoppedByErrorReminderMs) < STOPPED_BY_ERROR_REMINDER_INTERVAL_MS) {
            return;
        }
        Throwable failure = stoppedByError;
        LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: NON-RETRYABLE failure state active for topic='{}' group='{}'. "
                        + "Polling remains stopped until operator intervention (fix credentials/permissions/certificates and redeploy). "
                        + "policyErrorClass={} policyErrorMsg='{}' topStack={}",
                endpoint.getEffectiveTopic(), endpoint.getGroupId(),
                failure != null ? failure.getClass().getName() : "null",
                failure != null ? failure.getMessage() : "null",
                describeTopStack(failure, 6));
        lastStoppedByErrorReminderMs = now;
    }

    /**
     * Increments the consecutive-failure counter and triggers a consumer close+reinit
     * if either the count threshold or the time-duration threshold is exceeded.
     * The duration check protects against long poll intervals where a few failures
     * would otherwise mean waiting tens of minutes before reconnect.
     *
     * <p>Both counters are reset once a reconnect is triggered, so they measure failures
     * <em>since the last reconnect</em> rather than since the last success. Without that reset the
     * thresholds stayed exceeded for as long as the outage lasted, and the consumer was destroyed
     * and rebuilt on every single failed poll — a rebuild storm of the same shape the shared
     * producer was rate-limited against in 1.2.7, only unbounded. A reconnect now happens at most
     * once per {@code MAX_CONSECUTIVE_POLL_FAILURES} polls or once per
     * {@code MAX_POLL_FAILURE_DURATION_MS}, whichever comes first.
     */
    private void maybeReconnectAfterPollFailure() {
        long now = System.currentTimeMillis();
        consecutivePollFailures++;
        if (firstPollFailureMs == 0L) {
            firstPollFailureMs = now;
        }
        long durationMs = now - firstPollFailureMs;
        boolean countExceeded = consecutivePollFailures >= MAX_CONSECUTIVE_POLL_FAILURES;
        boolean durationExceeded = durationMs >= MAX_POLL_FAILURE_DURATION_MS;
        if (countExceeded || durationExceeded) {
            // ERROR, not WARN: WARN does not reach the CPI tenant trace file, so a consumer being
            // torn down and rebuilt left no visible record at all — the rebuild that follows logs
            // at INFO too. That made a reconnect indistinguishable from a consumer that had simply
            // gone quiet. It is affordable at ERROR only because of the reset below; unbounded it
            // would have added a second ERROR line to every failed poll.
            GroupProtocol protocol = currentGroupProtocol();
            LOG.error("[CPI-KAFKA-PLUS-DIAG] poll: closing consumer for reconnect (consecutiveFailures={} durationMs={} reason={} groupProtocol={}){}",
                    consecutivePollFailures, durationMs,
                    countExceeded ? (durationExceeded ? "count+duration" : "count") : "duration",
                    protocol.configValue(),
                    protocol == GroupProtocol.CONSUMER && !joinedOnce
                            ? " — the consumer group protocol has not joined the group yet; Group Protocol = Classic "
                                    + "forces this channel onto the classic protocol"
                            : "");
            initialized = false;
            closeConsumerQuietly();
            consecutivePollFailures = 0;
            firstPollFailureMs = 0L;
        }
    }

    /**
     * Delegates to the shared implementation. Kept as a local shorthand because it is called from
     * every diagnostic log statement in this class.
     */
    static String describeTopStack(Throwable t, int maxFrames) {
        return KafkaErrorHelper.describeTopStack(t, maxFrames);
    }

    /**
     * Copies a {@link ByteBuffer} into a fresh {@code byte[]} without mutating the buffer's
     * position. Used for poison-pill DLQ routing where {@link RecordDeserializationException#keyBuffer()}
     * and {@link RecordDeserializationException#valueBuffer()} may return direct buffers.
     * Returns {@code null} if the input is {@code null}.
     */
    static byte[] toByteArray(ByteBuffer bb) {
        if (bb == null) {
            return null;
        }
        byte[] arr = new byte[bb.remaining()];
        bb.duplicate().get(arr);
        return arr;
    }

    /**
     * Parse comma-separated topic string into a trimmed list.
     */
    static List<String> parseTopics(String topicString) {
        List<String> topics = new ArrayList<>();
        if (topicString != null) {
            for (String t : topicString.split(",")) {
                String trimmed = t.trim();
                if (!trimmed.isEmpty()) {
                    topics.add(trimmed);
                }
            }
        }
        if (topics.isEmpty()) {
            throw new IllegalArgumentException(UiLabels.field("topic") + " must name at least one topic, got: "
                    + UiLabels.quote(topicString));
        }
        return topics;
    }

    /**
     * Computes the effective {@code max.poll.interval.ms} value based on the user-configured
     * {@code pollingIntervalSeconds}. When {@code poll()} has not been called within
     * {@code max.poll.interval.ms}, the Kafka client's heartbeat thread (KIP-62) gives up the
     * membership: a dynamic member sends a {@code LeaveGroup} request, a static member sends none
     * and stops heartbeating, so the broker removes it after {@code session.timeout.ms}. With a
     * hardcoded 5-min default this dropped IFlows configured with longer polling intervals from
     * their group (issue #45).
     *
     * <p>Bounds:
     * <ul>
     *   <li>Polling-based: {@code pollingMs + 600_000} (10 min buffer for processing,
     *       scheduling slack, and downstream-call bursts on large batches).</li>
     *   <li>Hard cap: 22_200_000 ms (6 h 10 min) — bounds stuck-consumer detection even at the
     *       maximum allowed {@code pollingIntervalSeconds=21600} (= 6 h, whole-hour aligned
     *       so operators can plan poll cycles around predictable clock times).</li>
     * </ul>
     *
     * <p>Note: with a 10-min buffer the Kafka default (300_000 ms / 5 min) is always exceeded
     * for any positive polling interval, so an explicit floor is no longer necessary.
     */
    static int computeMaxPollIntervalMs(long pollingIntervalSeconds) {
        long pollingMs = Math.max(0L, pollingIntervalSeconds) * 1000L;
        long maxPollIntervalMs = pollingMs + 600_000L;
        maxPollIntervalMs = Math.min(maxPollIntervalMs, 22_200_000L);
        return (int) maxPollIntervalMs;
    }

    /** The {@code max.poll.interval.ms} this consumer runs with. */
    private int maxPollIntervalMs() {
        // In STREAMING the polling interval is ignored (and no longer validated), so it must not
        // feed into max.poll.interval.ms either. A continuously greedy consumer only needs the
        // 10-minute processing headroom that the SCHEDULED branch adds on top of its interval.
        return computeMaxPollIntervalMs(endpoint.isStreamingMode() ? 0L : endpoint.getPollingIntervalSeconds());
    }

    /**
     * How long after a {@code poll()} a record, batch or retry of its records may still be started:
     * half of {@code max.poll.interval.ms}, so that the last one started has the other half to finish
     * before the next {@code poll()} is due (#192).
     */
    private long pollTimeLimitMs() {
        return maxPollIntervalMs() / 2L;
    }

    /**
     * Minimum gap between two init-failure log entries. The keep-alive cap of #325 makes a
     * long-interval channel tick more often; a failing init must not log more often for it.
     */
    static long initFailureLogIntervalMs(long pollingIntervalSeconds, boolean streaming) {
        return streaming ? 0L : Math.min(pollingIntervalSeconds, INIT_FAILURE_LOG_INTERVAL_MAX_SECONDS) * 1000L;
    }

    /** Fixed delay between scheduler ticks, not the minimum interval between emits. */
    static long computeSchedulerDelaySeconds(long pollingIntervalSeconds) {
        return Math.min(pollingIntervalSeconds, KEEP_ALIVE_INTERVAL_SECONDS);
    }

    /**
     * Entscheidet, ob im aktuellen Tick ein Emit-Zyklus (Drain + Verarbeitung)
     * laufen soll. {@code lastEmitTimeMs == 0} bedeutet "noch nie emittiert" und
     * erzwingt einen Emit (erster Tick nach Start). Sonst ist ein Emit faellig,
     * wenn seit dem letzten Emit mindestens {@code pollingIntervalMs} vergangen
     * sind.
     *
     * <p>Package-private und static fuer direkte Unit-Tests.
     */
    static boolean isEmitDue(long lastEmitTimeMs, long nowMs, long pollingIntervalMs) {
        if (lastEmitTimeMs == 0L) {
            return true;
        }
        return (nowMs - lastEmitTimeMs) >= pollingIntervalMs;
    }

    /**
     * The group protocol a start begins with (#326): {@link GroupProtocol#CLASSIC} when Group Protocol
     * is CLASSIC (any letter case, spaces around it ignored), otherwise {@link GroupProtocol#CONSUMER}.
     * Every other value, also none (a channel on metadata 1.0 to 1.6), starts with CONSUMER and may
     * fall back once. Runs before the start checks, so it must not fail on a value they reject.
     */
    static GroupProtocol initialGroupProtocol(CpiKafkaPlusEndpoint endpoint) {
        String chosen = endpoint.getGroupProtocol();
        if (chosen != null && "CLASSIC".equalsIgnoreCase(chosen.trim())) {
            return GroupProtocol.CLASSIC;
        }
        return GroupProtocol.CONSUMER;
    }

    /** The group protocol {@link #buildConsumerProperties()} builds for. Package-private for tests. */
    GroupProtocol currentGroupProtocol() {
        GroupProtocolSelector selector = protocolSelector;
        return selector == null ? GroupProtocol.CLASSIC : selector.current();
    }

    /** Forces the group protocol without a start. Package-private for tests. */
    void useGroupProtocolForTest(GroupProtocol protocol) {
        protocolSelector = new GroupProtocolSelector(protocol);
    }

    Properties buildConsumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, endpoint.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, endpoint.getGroupId());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, endpoint.getAutoOffsetReset());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, endpoint.getMaxPollRecords());
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG,
                endpoint.getMaxPartitionFetchSizeKb() * 1024);
        // Enable true broker-side batching: the broker accumulates fetchMinBytes (or waits up to
        // fetchMaxWaitMs) before responding, reducing small/frequent batches under low load.
        // Defaults (1 / 500) match the Kafka client defaults, so existing configs are unaffected.
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, endpoint.getFetchMinBytes());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, endpoint.getFetchMaxWaitMs());

        boolean autoCommit = "AUTO".equalsIgnoreCase(endpoint.getCommitStrategy());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, autoCommit);
        if (autoCommit) {
            props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);
        }

        // max.poll.interval.ms must be >= the Camel polling tick. Otherwise the Java
        // client (heartbeat thread, KIP-62) gives up the membership between poll() calls
        // (a static member without a LeaveGroup request, so the broker removes it after
        // session.timeout.ms) and the consumer drops from the group (symptom: State=EMPTY,
        // 0 active consumers, duplicate processing on rejoin). See issue #45.
        int maxPollIntervalMs = maxPollIntervalMs();
        String maxPollBranch;
        if (maxPollIntervalMs == 22_200_000) {
            maxPollBranch = "HARD_CAP_6H_10MIN";
        } else if (endpoint.isStreamingMode()) {
            maxPollBranch = "STREAMING_10MIN_HEADROOM";
        } else {
            maxPollBranch = "POLLING_PLUS_10MIN_BUFFER";
        }
        if (!initFailureLogSuppressed) {
            LOG.error("[CPI-KAFKA-PLUS-DIAG] max.poll.interval.ms={} ms (branch={}, pollingIntervalSeconds={}s)",
                    maxPollIntervalMs, maxPollBranch, endpoint.getPollingIntervalSeconds());
        }
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollIntervalMs);

        if (currentGroupProtocol() == GroupProtocol.CONSUMER) {
            // KIP-848 (#326): the broker assigns partitions and owns the session and heartbeat
            // timing (group.consumer.* broker configs). The client rejects
            // partition.assignment.strategy, session.timeout.ms and heartbeat.interval.ms
            // with a ConfigException under this protocol, so none of them is set.
            props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.configValue());
        } else {
            // Group-membership hardening — prevents rebalance storms when the bundle
            // runs on multiple CPI worker nodes with the same group.id. Typical failure
            // mode without these settings: N nodes join, only M<=partition-count get a
            // partition assigned, the remaining N-M are idle standby members. Any
            // transient disconnect of a standby triggers a full rebalance which, with
            // the default RangeAssignor, revokes ALL assignments (stop-the-world) —
            // the active consumer loses its partition, the next poll() reassigns,
            // offset commit often races with the revoke → lag is not reduced, the
            // whole cycle repeats (PREPARING_REBALANCE ↔ STABLE flapping).
            //
            // CooperativeStickyAssignor switches to incremental cooperative rebalance:
            // only partitions that actually change ownership are revoked. The active
            // consumer keeps its partition across most rebalances, so idle members
            // joining/leaving no longer interrupts active consumption.
            //
            // session.timeout.ms = 30 s (relaxed from the previous 10 s hotfix, which
            // was set very aggressively to expedite zombie-member cleanup but caused
            // false-positive evictions under load: a single GC pause or saturated
            // heartbeat thread now takes ~10 s to recover, which exceeds 10 s and
            // triggers an unnecessary rebalance — see issue #45). 30 s gives enough
            // headroom for normal worker-node hiccups while still cleaning up real
            // zombie members from a previous deployment within ~30 s.
            // heartbeat.interval.ms must remain ≤ session.timeout.ms / 3 so the
            // client gets at least three heartbeat attempts before being evicted.
            props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
            props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, SESSION_TIMEOUT_MS);       // 30 s
            props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, SESSION_TIMEOUT_MS / 3); // 10 s (≤ session/3)
        }

        // Static Membership (KIP-345) -- a stable group.instance.id makes the
        // broker recognize a returning pod within session.timeout.ms WITHOUT
        // triggering a rebalance. CF_INSTANCE_INDEX is set by Cloud Foundry per
        // worker instance and stable across restarts of the same instance slot
        // (e.g. "0".."6" for 7 instances). Falls back to HOSTNAME if not on CF
        // (e.g. local Camel test). If neither is available, static membership is
        // skipped and the consumer falls back to dynamic membership (auto-UUID
        // member.id, every reconnect counts as a new member -> rebalance).
        // The id is the same for every channel with this group ID on a worker with this
        // suffix, so two such channels (a copied iFlow, or the same group ID on another
        // tenant of the same cluster) fence each other with FencedInstanceIdException (#193).
        String memberSuffix = NodeIdentity.memberSuffix();
        if (memberSuffix != null) {
            String groupInstanceId = endpoint.getGroupId() + "-" + memberSuffix;
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, groupInstanceId);
            if (!initFailureLogSuppressed) {
                LOG.error("[CPI-KAFKA-PLUS-DIAG] group.instance.id={} (static membership enabled)",
                        groupInstanceId);
            }
        } else if (!initFailureLogSuppressed) {
            LOG.error("[CPI-KAFKA-PLUS-DIAG] group.instance.id NOT set "
                    + "(neither CF_INSTANCE_INDEX nor HOSTNAME available) -- using dynamic membership");
        }

        // Connection timeouts — prevent blocking CPI worker nodes on SSL/network hangs
        props.put("socket.connection.setup.timeout.ms", 10000);        // 10s TCP/SSL handshake timeout
        props.put("socket.connection.setup.timeout.max.ms", 30000);    // 30s backoff upper bound
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);    // 30s request timeout
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 60000); // 60s for commitSync() etc.

        String adapterInstanceId = endpoint.getCamelContext().getGlobalOption("adapterInstanceID");
        if (adapterInstanceId != null && !adapterInstanceId.isEmpty()) {
            props.put(ConsumerConfig.CLIENT_ID_CONFIG,
                    endpoint.getGroupId() + "-" + adapterInstanceId);
        }

        // Security
        SecurityConfigHelper.configureSecurityProperties(props, endpoint);

        return props;
    }

    private void closeConsumerQuietly() {
        if (kafkaConsumer != null) {
            try {
                BundleBackedClassLoader.runWithBundleClassLoader(getClass(),
                        () -> kafkaConsumer.close(Duration.ofSeconds(5)));
            } catch (Throwable t) {
                logConsumerCloseFailure("closeConsumerQuietly", t);
            } finally {
                kafkaConsumer = null;
            }
        }
    }

    private void logConsumerCloseFailure(String phase, Throwable t) {
        if (ClassSpaceFaults.isWiringInvalid(t) || t instanceof LinkageError) {
            AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.close.failed")
                    .with("phase", phase)
                    .with("topic", endpoint.getEffectiveTopic())
                    .with("groupId", endpoint.getGroupId())
                    .with("reason", "class space of this bundle revision is gone (adapter updated while the iFlow was "
                            + "running); the consumer cannot leave the group and will expire after session.timeout.ms")
                    .with("action", "redeploy the integration flow"), t);
        } else {
            LOG.warn("[CPI-KAFKA-PLUS-DIAG] {}: error closing KafkaConsumer: {}", phase, t.getMessage());
        }
    }
}
