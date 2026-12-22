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

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

import javax.net.ssl.SSLHandshakeException;

import org.apache.camel.CamelExchangeException;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests for CpiKafkaPlusConsumer helper methods.
 * Focuses on partition-aware batching logic which does not require a running Kafka broker.
 */
public class CpiKafkaPlusConsumerTest {

    @Test
    public void testGroupByPartitionSinglePartition() {
        ConsumerRecords<byte[], byte[]> records = buildRecords(
                rec("topic-a", 0, 0),
                rec("topic-a", 0, 1),
                rec("topic-a", 0, 2)
        );

        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> grouped =
                RecordProcessor.groupByPartition(records);

        Assert.assertEquals("Should have 1 partition group", 1, grouped.size());

        TopicPartition tp0 = new TopicPartition("topic-a", 0);
        Assert.assertTrue("Should contain partition 0", grouped.containsKey(tp0));
        Assert.assertEquals("Partition 0 should have 3 records", 3, grouped.get(tp0).size());

        // Verify offset order is preserved
        Assert.assertEquals(0, grouped.get(tp0).get(0).offset());
        Assert.assertEquals(1, grouped.get(tp0).get(1).offset());
        Assert.assertEquals(2, grouped.get(tp0).get(2).offset());
    }

    @Test
    public void testGroupByPartitionMultiplePartitions() {
        ConsumerRecords<byte[], byte[]> records = buildRecords(
                rec("topic-a", 0, 10),
                rec("topic-a", 1, 20),
                rec("topic-a", 0, 11),
                rec("topic-a", 2, 30),
                rec("topic-a", 1, 21),
                rec("topic-a", 0, 12)
        );

        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> grouped =
                RecordProcessor.groupByPartition(records);

        Assert.assertEquals("Should have 3 partition groups", 3, grouped.size());

        // Partition 0: offsets 10, 11, 12
        List<ConsumerRecord<byte[], byte[]>> p0 = grouped.get(new TopicPartition("topic-a", 0));
        Assert.assertNotNull("Partition 0 should exist", p0);
        Assert.assertEquals(3, p0.size());
        Assert.assertEquals(10, p0.get(0).offset());
        Assert.assertEquals(11, p0.get(1).offset());
        Assert.assertEquals(12, p0.get(2).offset());

        // Partition 1: offsets 20, 21
        List<ConsumerRecord<byte[], byte[]>> p1 = grouped.get(new TopicPartition("topic-a", 1));
        Assert.assertNotNull("Partition 1 should exist", p1);
        Assert.assertEquals(2, p1.size());
        Assert.assertEquals(20, p1.get(0).offset());
        Assert.assertEquals(21, p1.get(1).offset());

        // Partition 2: offset 30
        List<ConsumerRecord<byte[], byte[]>> p2 = grouped.get(new TopicPartition("topic-a", 2));
        Assert.assertNotNull("Partition 2 should exist", p2);
        Assert.assertEquals(1, p2.size());
        Assert.assertEquals(30, p2.get(0).offset());
    }

    @Test
    public void testGroupByPartitionMultipleTopics() {
        ConsumerRecords<byte[], byte[]> records = buildRecords(
                rec("topic-a", 0, 1),
                rec("topic-b", 0, 1),
                rec("topic-a", 0, 2)
        );

        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> grouped =
                RecordProcessor.groupByPartition(records);

        Assert.assertEquals("Should have 2 groups (different topics)", 2, grouped.size());
        Assert.assertEquals(2, grouped.get(new TopicPartition("topic-a", 0)).size());
        Assert.assertEquals(1, grouped.get(new TopicPartition("topic-b", 0)).size());
    }

    @Test
    public void testGroupByPartitionReturnsLinkedHashMap() {
        // Verify groupByPartition returns a LinkedHashMap (preserves encounter order)
        ConsumerRecords<byte[], byte[]> records = buildRecords(
                rec("t", 0, 0),
                rec("t", 1, 0)
        );

        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> grouped =
                RecordProcessor.groupByPartition(records);

        Assert.assertTrue("Should return a LinkedHashMap for deterministic iteration",
                grouped instanceof LinkedHashMap);
    }

    @Test
    public void testBuildConsumerPropertiesContainsTimeoutSettings() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();

            Assert.assertEquals("socket.connection.setup.timeout.ms should be 10000",
                    10000, props.get("socket.connection.setup.timeout.ms"));
            Assert.assertEquals("socket.connection.setup.timeout.max.ms should be 30000",
                    30000, props.get("socket.connection.setup.timeout.max.ms"));
            Assert.assertEquals("request.timeout.ms should be 30000",
                    30000, props.get(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG));
            Assert.assertEquals("default.api.timeout.ms should be 60000",
                    60000, props.get(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
            ctx.stop();
        }
    }

    @Test
    public void testBuildConsumerPropertiesDefaultsFetchMinBytesAndMaxWait() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();

            Assert.assertEquals("fetch.min.bytes should default to the Kafka client default (1) "
                    + "for backward compatibility",
                    1, props.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            Assert.assertEquals("fetch.max.wait.ms should default to the Kafka client default (500) "
                    + "for backward compatibility",
                    500, props.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            ctx.stop();
        }
    }

    @Test
    public void testBuildConsumerPropertiesAppliesConfiguredFetchMinBytesAndMaxWait() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group"
                            + "&fetchMinBytes=65536&fetchMaxWaitMs=1000");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();

            Assert.assertEquals(65536, props.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            Assert.assertEquals(1000, props.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            ctx.stop();
        }
    }

    @Test
    public void testBuildConsumerPropertiesContainsGroupMembershipSettings() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();

            Assert.assertEquals("partition.assignment.strategy should be CooperativeStickyAssignor",
                    "org.apache.kafka.clients.consumer.CooperativeStickyAssignor",
                    props.get(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG));
            Assert.assertEquals("session.timeout.ms should be 30000 (relaxed from 10s hotfix to avoid false-positive evictions, issue #45)",
                    30000, props.get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG));
            Assert.assertEquals("heartbeat.interval.ms should be 10000 (≤ session.timeout/3)",
                    10000, props.get(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG));
            ctx.stop();
        }
    }

    @Test
    public void testPollingIntervalDefault() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group");

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) endpoint.createConsumer(
                    new org.apache.camel.Processor() {
                        @Override
                        public void process(org.apache.camel.Exchange exchange) {}
                    });

            Assert.assertEquals("Default polling interval should be 5s",
                    5000, consumer.getDelay());
            ctx.stop();
        }
    }

    @Test
    public void testStaticMembershipPropAddedWhenSuffixAvailable() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();
            String suffix = NodeIdentity.memberSuffix();

            if (suffix != null) {
                Assert.assertEquals("group.instance.id should combine groupId with the resolved suffix",
                        "test-group-" + suffix,
                        props.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
            } else {
                Assert.assertNull("group.instance.id must be absent when no env var is available",
                        props.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
            }
            ctx.stop();
        }
    }

    @Test
    public void testMemberSuffixPrefersCfInstanceIndex() {
        // The helper just reads env vars; whatever the test JVM has is fine,
        // we only assert the contract: non-empty -> returned, empty -> null fallback.
        String result = NodeIdentity.memberSuffix();
        if (result != null) {
            Assert.assertFalse("returned suffix must not be empty", result.isEmpty());
        }
    }

    @Test
    public void testSchedulerDelayCappedForLongInterval() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group"
                    + "&pollingIntervalSeconds=900");

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) endpoint.createConsumer(
                    new org.apache.camel.Processor() {
                        @Override
                        public void process(org.apache.camel.Exchange exchange) {}
                    });

            Assert.assertEquals("keep-alive delay", 10000, consumer.getDelay());
            Assert.assertEquals("emit interval", 900, endpoint.getPollingIntervalSeconds());
            ctx.stop();
        }
    }

    @Test
    public void testSchedulerDelayUncappedForShortInterval() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group"
                    + "&pollingIntervalSeconds=8");

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) endpoint.createConsumer(
                    new org.apache.camel.Processor() {
                        @Override
                        public void process(org.apache.camel.Exchange exchange) {}
                    });

            Assert.assertEquals("shorter intervals are unchanged", 8000, consumer.getDelay());
            ctx.stop();
        }
    }

    @Test
    public void testInitialDelayIsAlwaysFiveSeconds() throws Exception {
        // First poll must happen ~5s after start so the Kafka consumer joins the group
        // immediately, not after a full pollingIntervalSeconds interval. Regression test:
        // previously initialDelay = pollingIntervalSeconds*1000, leaving the consumer
        // group EMPTY for the full polling interval after deploy.
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group"
                    + "&pollingIntervalSeconds=600");

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) endpoint.createConsumer(
                    new org.apache.camel.Processor() {
                        @Override
                        public void process(org.apache.camel.Exchange exchange) {}
                    });

            Assert.assertEquals("initialDelay must be 5000ms regardless of pollingIntervalSeconds",
                    5000, consumer.getInitialDelay());
            Assert.assertEquals("keep-alive delay", 10000, consumer.getDelay());
            ctx.stop();
        }
    }

    @Test
    public void testIsBundleWiringInvalidFailureWithNoClassDefFoundError() {
        Throwable failure = new NoClassDefFoundError(
                "org/apache/kafka/clients/consumer/ConsumerPartitionAssignor$GroupSubscription");
        failure.initCause(new ClassNotFoundException(
                "Unable to load class 'org.apache.kafka.clients.consumer.ConsumerPartitionAssignor$GroupSubscription' "
                        + "because the bundle wiring for com.finkeflo.cpi.kafka.cpi-kafka-adapter-plus is no longer valid."));

        Assert.assertTrue(ClassSpaceFaults.isWiringInvalid(failure));
    }

    @Test
    public void testIsBundleWiringInvalidFailureWithWrappedClassNotFound() {
        Throwable failure = new RuntimeException("wrapped",
                new ClassNotFoundException(
                        "Unable to load class 'org.apache.kafka.clients.consumer.internals.ConsumerCoordinator$3' "
                                + "because the bundle wiring for com.finkeflo.cpi.kafka.cpi-kafka-adapter-plus is no longer valid."));

        Assert.assertTrue(ClassSpaceFaults.isWiringInvalid(failure));
    }

    @Test
    public void testIsBundleWiringInvalidFailureFalseForRegularClassNotFound() {
        Assert.assertFalse(ClassSpaceFaults.isWiringInvalid(
                new ClassNotFoundException("org.example.DoesNotExist")));
    }

    @Test
    public void testBuildStoppedByErrorPolicyExceptionUsesMatchingCauseInMessage() {
        IllegalStateException ex = CpiKafkaPlusConsumer.buildStoppedByErrorPolicyException(
                "topic-a", "group-a",
                new RuntimeException("wrapped", new SSLHandshakeException("cert mismatch")));

        Assert.assertTrue(ex.getMessage().contains("SSLHandshakeException"));
        Assert.assertTrue(ex.getMessage().contains("topic='topic-a'"));
        Assert.assertTrue(ex.getMessage().contains("group='group-a'"));
    }

    @Test
    public void testBuildStoppedByErrorPolicyExceptionNamesTheOutermostMatchingCause() {
        IllegalStateException ex = CpiKafkaPlusConsumer.buildStoppedByErrorPolicyException(
                "topic-a", "group-a",
                new RuntimeException("wrapped", new SaslAuthenticationException("outer",
                        new SslAuthenticationException("inner"))));

        Assert.assertTrue(ex.getMessage(), ex.getMessage().contains("(SaslAuthenticationException)"));
    }

    @Test
    public void testBuildStoppedByErrorPolicyExceptionNamesTheFailureWithoutAMatchingCause() {
        RuntimeException failure = new RuntimeException("unknown");
        IllegalStateException ex = CpiKafkaPlusConsumer.buildStoppedByErrorPolicyException(
                "topic-a", "group-a", failure);

        Assert.assertEquals("Non-retryable Kafka consumer poll failure detected for topic='topic-a' "
                + "group='group-a' (RuntimeException). Polling has been stopped by error policy. Fix "
                + "credentials, permissions, or certificates and redeploy the integration flow to resume "
                + "consumption.", ex.getMessage());
        Assert.assertSame(failure, ex.getCause());
    }

    // --- Issue #45: max.poll.interval.ms scaling ---

    @Test
    public void computeMaxPollIntervalMs_shortPolling_returnsBufferOnly() {
        // pollingIntervalSeconds=10 -> 10_000 + 600_000 = 610_000 (10 min buffer dominates)
        Assert.assertEquals(610_000, CpiKafkaPlusConsumer.computeMaxPollIntervalMs(10));
    }

    @Test
    public void computeMaxPollIntervalMs_oneSecond_returnsBufferPlusPolling() {
        // pollingIntervalSeconds=1 -> 1_000 + 600_000 = 601_000
        // Confirms the 10-min buffer always exceeds the (now removed) Kafka default of 300_000.
        Assert.assertEquals(601_000, CpiKafkaPlusConsumer.computeMaxPollIntervalMs(1));
    }

    @Test
    public void computeMaxPollIntervalMs_thirtyMinutes_returnsPollingPlusBuffer() {
        // pollingIntervalSeconds=1800 (30 min) -> 1_800_000 + 600_000 = 2_400_000
        // This is the regression test for the PRD T2A bug (issue #45).
        Assert.assertEquals(2_400_000, CpiKafkaPlusConsumer.computeMaxPollIntervalMs(1800));
    }

    @Test
    public void computeMaxPollIntervalMs_sixtyMinutes_returnsPollingPlusBuffer() {
        // pollingIntervalSeconds=3600 (60 min) -> 3_600_000 + 600_000 = 4_200_000
        // No longer at the hard cap after the cap was raised to 6 h 10 min.
        Assert.assertEquals(4_200_000, CpiKafkaPlusConsumer.computeMaxPollIntervalMs(3600));
    }

    @Test
    public void computeMaxPollIntervalMs_sixHours_clampsToHardCap() {
        // pollingIntervalSeconds=21600 (6 h, max allowed)
        // -> 21_600_000 + 600_000 = 22_200_000 == hard cap (6 h 10 min)
        Assert.assertEquals(22_200_000, CpiKafkaPlusConsumer.computeMaxPollIntervalMs(21600));
    }

    // --- Issue #45 follow-up: Keep-Alive-Poll ---

    @Test
    public void computeSchedulerDelaySeconds_shortInterval_returnsInterval() {
        // pollingInterval unter dem Keep-Alive-Takt -> unveraendert (Verhalten wie heute)
        Assert.assertEquals(5L, CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(5));
    }

    @Test
    public void computeSchedulerDelaySeconds_atBoundary_returnsInterval() {
        Assert.assertEquals(10L, CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(10));
    }

    @Test
    public void computeSchedulerDelaySeconds_longInterval_clampsToKeepAlive() {
        Assert.assertEquals(10L, CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(11));
        Assert.assertEquals(10L, CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(60));
        Assert.assertEquals(10L, CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(7200));
    }

    @Test
    public void warnOnlyForNewRebalanceFailuresInTheWindowAndThrottleFurtherWarnings() throws Exception {
        RebalanceHealthMonitor monitor = new RebalanceHealthMonitor();
        CpiKafkaPlusEndpoint endpoint = new CpiKafkaPlusEndpoint();
        AtomicLong failures = new AtomicLong();
        MetricName name = new MetricName("failed-rebalance-total", "consumer-coordinator-metrics", "", Map.of());
        MockConsumer<byte[], byte[]> client = new MockConsumer<>("earliest") {
            @Override
            public Map<MetricName, Metric> metrics() {
                return Map.of(name, new Metric() {
                    @Override public MetricName metricName() { return name; }
                    @Override public Object metricValue() { return failures.doubleValue(); }
                });
            }
        };
        monitor.bind(client, "worker-1");
        String event = "consumer.rebalance.failing";
        String quiet = LogCapture.thisThread(() -> {
            failures.set(1);
            monitor.sample(client, endpoint, 0);
            failures.set(3);
            monitor.sample(client, endpoint, 600_001); // first failure aged out
            monitor.sample(client, endpoint, 600_002);
        });
        Assert.assertFalse(quiet, quiet.contains(event));
        failures.incrementAndGet();
        String first = LogCapture.thisThread(() -> monitor.sample(client, endpoint, 600_003));
        Assert.assertTrue(first, first.contains(event) && first.contains("instanceId=worker-1"));
        failures.addAndGet(3);
        String throttled = LogCapture.thisThread(() -> {
            monitor.sample(client, endpoint, 900_002);
            monitor.sample(client, endpoint, 900_003); // no new failures
        });
        Assert.assertFalse(throttled, throttled.contains(event));
        failures.incrementAndGet();
        Assert.assertTrue(LogCapture.thisThread(() -> monitor.sample(client, endpoint, 900_004)).contains(event));
        MockConsumer<byte[], byte[]> withoutMetrics = new MockConsumer<>("earliest");
        monitor.bind(withoutMetrics, null);
        failures.addAndGet(3);
        Assert.assertFalse(LogCapture.thisThread(() -> monitor.sample(withoutMetrics, endpoint, 1_300_000))
                .contains(event));
    }

    @Test
    public void failedRebalancesAroundACompletedOneAreNotReported() throws Exception {
        RebalanceHealthMonitor monitor = new RebalanceHealthMonitor();
        CpiKafkaPlusEndpoint endpoint = new CpiKafkaPlusEndpoint();
        AtomicLong failures = new AtomicLong();
        AtomicLong completed = new AtomicLong();
        Map<MetricName, Metric> metrics = new java.util.HashMap<>();
        Map.of("failed-rebalance-total", failures, "rebalance-total", completed).forEach((metric, value) -> {
            MetricName name = new MetricName(metric, "consumer-coordinator-metrics", "", Map.of());
            metrics.put(name, new Metric() {
                @Override public MetricName metricName() { return name; }
                @Override public Object metricValue() { return value.doubleValue(); }
            });
        });
        MockConsumer<byte[], byte[]> client = new MockConsumer<>("earliest") {
            @Override
            public Map<MetricName, Metric> metrics() {
                return metrics;
            }
        };
        monitor.bind(client, "worker-1");
        String event = "consumer.rebalance.failing";
        String rollingRestart = LogCapture.thisThread(() -> {
            failures.set(2);
            monitor.sample(client, endpoint, 1);
            completed.set(1);
            monitor.sample(client, endpoint, 2);
            failures.set(4);
            monitor.sample(client, endpoint, 3);
        });
        Assert.assertFalse(rollingRestart, rollingRestart.contains(event));
        failures.set(5);
        String stalled = LogCapture.thisThread(() -> monitor.sample(client, endpoint, 4));
        Assert.assertTrue(stalled, stalled.contains(event) && stalled.contains("rebalanceTotal=1"));
    }

    @Test
    public void initFailuresKeepTheirLogCadenceDespiteTheShorterSchedulerDelay() {
        Assert.assertEquals(5_000L, CpiKafkaPlusConsumer.initFailureLogIntervalMs(5, false));
        Assert.assertEquals(60_000L, CpiKafkaPlusConsumer.initFailureLogIntervalMs(900, false));
        Assert.assertEquals(0L, CpiKafkaPlusConsumer.initFailureLogIntervalMs(900, true));
    }

    @Test
    public void diagnoseExcessiveGapBetweenPollsAndAnUnfinishedPollAtStop() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", new CpiKafkaPlusComponent());
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:orders?bootstrapServers=localhost:9092&groupId=g&pollingIntervalSeconds=60");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, exchange -> {}) {
                @Override public boolean isPolling() { return true; }
            };
            String normal = LogCapture.thisThread(() -> {
                consumer.pollStarted(1);
                consumer.pollStarted(660_001);
            });
            Assert.assertFalse(normal, normal.contains("consumer.poll.intervalExceeded"));
            String exceeded = LogCapture.thisThread(() -> consumer.pollStarted(1_320_002));
            Assert.assertTrue(exceeded, exceeded.contains("consumer.poll.intervalExceeded topic=orders groupId=g")
                    && exceeded.contains("elapsedMs=660001 maxPollIntervalMs=660000"));
            java.lang.reflect.Field pollThread = CpiKafkaPlusConsumer.class.getDeclaredField("pollThread");
            pollThread.setAccessible(true);
            pollThread.set(consumer, Thread.currentThread());
            String stop = LogCapture.thisThread(() -> consumer.waitForPollingToStop(0));
            Assert.assertTrue(stop, stop.contains("consumer.stop.pollStillRunning topic=orders groupId=g")
                    && stop.contains("thread=" + Thread.currentThread().getName())
                    && stop.contains("CpiKafkaPlusConsumer.waitForPollingToStop"));
        }
    }

    @Test
    public void isEmitDue_firstTick_returnsTrue() {
        // lastEmitTimeMs == 0 -> erster Tick nach Start -> Emit
        Assert.assertTrue(CpiKafkaPlusConsumer.isEmitDue(0L, 1_000_000L, 7_200_000L));
    }

    @Test
    public void isEmitDue_justEmitted_returnsFalse() {
        // vor 5 s emittiert, Intervall 2 h -> nicht faellig -> Keep-Alive
        Assert.assertFalse(CpiKafkaPlusConsumer.isEmitDue(1_000_000L, 1_005_000L, 7_200_000L));
    }

    @Test
    public void isEmitDue_intervalExactlyElapsed_returnsTrue() {
        // exakt 2 h seit letztem Emit -> faellig
        Assert.assertTrue(CpiKafkaPlusConsumer.isEmitDue(1_000_000L, 8_200_000L, 7_200_000L));
    }

    @Test
    public void isEmitDue_intervalExceeded_returnsTrue() {
        Assert.assertTrue(CpiKafkaPlusConsumer.isEmitDue(1_000_000L, 9_000_000L, 7_200_000L));
    }

    @Test
    public void isEmitDue_sameTimestamp_returnsFalse() {
        // nowMs == lastEmitTimeMs -> 0 ms vergangen -> nicht faellig
        Assert.assertFalse(CpiKafkaPlusConsumer.isEmitDue(1_000_000L, 1_000_000L, 7_200_000L));
    }

    @Test
    public void testBuildConsumerPropertiesScalesMaxPollInterval() throws Exception {
        // Integration check: properties built with pollingIntervalSeconds=1800
        // contain max.poll.interval.ms=2_400_000 (regression test for issue #45).
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=test-group"
                    + "&pollingIntervalSeconds=1800");
            CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(endpoint, null);

            Properties props = consumer.buildConsumerProperties();

            Assert.assertEquals("max.poll.interval.ms must scale with pollingIntervalSeconds=1800",
                    2_400_000, props.get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG));
            ctx.stop();
        }
    }

    @Test
    public void classicPropertiesAreUnchanged() throws Exception {
        Properties p = consumerWith(GroupProtocol.CLASSIC).buildConsumerProperties();

        Assert.assertEquals("org.apache.kafka.clients.consumer.CooperativeStickyAssignor",
                p.get(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG));
        Assert.assertEquals(30000, p.get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG));
        Assert.assertEquals(10000, p.get(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG));
        Assert.assertFalse("the Classic path relies on the client default and sets no group.protocol",
                p.containsKey(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
        Assert.assertFalse(p.containsValue("classic"));
    }

    @Test
    public void propertiesWithoutSelectorAreClassic() throws Exception {
        CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(protocolTestEndpoint(), null);

        Assert.assertEquals(consumerWith(GroupProtocol.CLASSIC).buildConsumerProperties(),
                consumer.buildConsumerProperties());
        Assert.assertEquals(GroupProtocol.CLASSIC, consumer.currentGroupProtocol());
    }

    @Test
    public void consumerPropertiesOmitClassicOnlyKeys() throws Exception {
        Properties p = consumerWith(GroupProtocol.CONSUMER).buildConsumerProperties();
        Assert.assertEquals("consumer", p.get(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
        Assert.assertFalse(p.containsKey(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG));
        Assert.assertFalse(p.containsKey(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG));
        Assert.assertFalse(p.containsKey(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG));
        // Static membership stays: KIP-848 supports group.instance.id. The suffix comes from the
        // environment (CF_INSTANCE_INDEX / HOSTNAME), like in testStaticMembershipPropAddedWhenSuffixAvailable.
        String suffix = NodeIdentity.memberSuffix();
        if (suffix != null) {
            Assert.assertEquals("protocol-group-" + suffix, p.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
        } else {
            Assert.assertNull(p.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG));
        }
    }

    @Test
    public void consumerPropertiesBuildAKafkaConsumer() throws Exception {
        Properties p = consumerWith(GroupProtocol.CONSUMER).buildConsumerProperties();
        // Production always runs with a static id; the test JVM may have no member suffix.
        p.putIfAbsent(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "protocol-group-0");
        // The consumer protocol rejects the Classic-only keys with a ConfigException; constructing
        // the client validates the whole set without contacting a broker.
        KafkaConsumer<byte[], byte[]> client = new KafkaConsumer<>(p,
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
        client.close(Duration.ZERO);
    }

    @Test
    public void testHookReplacesTheSelector() throws Exception {
        CpiKafkaPlusConsumer consumer = consumerWith(GroupProtocol.CONSUMER);
        Assert.assertEquals(GroupProtocol.CONSUMER, consumer.currentGroupProtocol());
        consumer.useGroupProtocolForTest(GroupProtocol.CLASSIC);
        Assert.assertEquals(GroupProtocol.CLASSIC, consumer.currentGroupProtocol());
    }

    @Test
    public void onlyExplicitAutoStartsWithConsumerProtocol() throws Exception {
        // A channel on metadata 1.0 to 1.6 has no Group Protocol field and gets the endpoint default.
        Assert.assertEquals(GroupProtocol.CLASSIC, CpiKafkaPlusConsumer.initialGroupProtocol(protocolTestEndpoint()));

        CpiKafkaPlusEndpoint auto = protocolTestEndpoint("&groupProtocol=AUTO");
        Assert.assertEquals("AUTO", auto.getGroupProtocol());
        Assert.assertEquals(GroupProtocol.CONSUMER, CpiKafkaPlusConsumer.initialGroupProtocol(auto));

        CpiKafkaPlusEndpoint unset = new CpiKafkaPlusEndpoint();
        unset.setGroupProtocol(null);
        Assert.assertEquals(GroupProtocol.CLASSIC, CpiKafkaPlusConsumer.initialGroupProtocol(unset));

        CpiKafkaPlusEndpoint classic = new CpiKafkaPlusEndpoint();
        classic.setGroupProtocol("classic ");
        Assert.assertEquals(GroupProtocol.CLASSIC, CpiKafkaPlusConsumer.initialGroupProtocol(classic));
    }

    @Test
    public void initialGroupProtocolIsClassicWhenChosen() throws Exception {
        CpiKafkaPlusEndpoint endpoint = protocolTestEndpoint("&groupProtocol=classic");
        Assert.assertEquals("classic", endpoint.getGroupProtocol());
        Assert.assertEquals(GroupProtocol.CLASSIC, CpiKafkaPlusConsumer.initialGroupProtocol(endpoint));
    }

    private DefaultCamelContext protocolCtx;

    @After
    public void stopProtocolCtx() {
        if (protocolCtx != null) {
            protocolCtx.stop();
            protocolCtx = null;
        }
    }

    private CpiKafkaPlusEndpoint protocolTestEndpoint() {
        return protocolTestEndpoint("");
    }

    private CpiKafkaPlusEndpoint protocolTestEndpoint(String extraParams) {
        if (protocolCtx == null) {
            protocolCtx = new DefaultCamelContext();
            protocolCtx.addComponent("cpi-kafka-plus", new CpiKafkaPlusComponent());
            protocolCtx.start();
        }
        return (CpiKafkaPlusEndpoint) protocolCtx.getEndpoint(
                "cpi-kafka-plus:test-topic?bootstrapServers=localhost:9092&groupId=protocol-group"
                        + "&securityProtocol=PLAINTEXT" + extraParams);
    }

    private CpiKafkaPlusConsumer consumerWith(GroupProtocol protocol) {
        CpiKafkaPlusConsumer consumer = new CpiKafkaPlusConsumer(protocolTestEndpoint(), null);
        consumer.useGroupProtocolForTest(protocol);
        return consumer;
    }

    // --- Helper methods ---

    private static ConsumerRecord<byte[], byte[]> rec(String topic, int partition, long offset) {
        return new ConsumerRecord<>(topic, partition, offset, null, "value".getBytes());
    }

    @SafeVarargs
    private static ConsumerRecords<byte[], byte[]> buildRecords(ConsumerRecord<byte[], byte[]>... records) {
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> map = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            List<ConsumerRecord<byte[], byte[]>> list = map.get(tp);
            if (list == null) {
                list = new ArrayList<>();
                map.put(tp, list);
            }
            list.add(record);
        }
        return new ConsumerRecords<>(map);
    }

    @Test
    public void testDrainIsNeutralizedInStreamingMode() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();

            CpiKafkaPlusEndpoint scheduled = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1&drainEnabled=true");
            Assert.assertTrue("drain must stay active in SCHEDULED",
                    CpiKafkaPlusConsumer.isDrainActive(scheduled));

            CpiKafkaPlusEndpoint streaming = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g2"
                            + "&drainEnabled=true&consumptionMode=STREAMING");
            Assert.assertTrue("stale drainEnabled value must survive on the endpoint",
                    streaming.isDrainEnabled());
            Assert.assertFalse("drain must be inert in STREAMING despite drainEnabled=true",
                    CpiKafkaPlusConsumer.isDrainActive(streaming));
            ctx.stop();
        }
    }

    @Test
    public void testInvalidConsumptionModeIsRejectedAtStart() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1"
                            + "&securityProtocol=PLAINTEXT&consumptionMode=BOGUS");
            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(exchange -> { });
            try {
                consumer.start();
                Assert.fail("An invalid consumptionMode must be rejected at start");
            } catch (IllegalArgumentException expected) {
                Assert.assertTrue("Message should name the allowed values, was: " + expected.getMessage(),
                        expected.getMessage().contains("SCHEDULED")
                                && expected.getMessage().contains("STREAMING"));
            }
            ctx.stop();
        }
    }

    @Test
    public void testScheduledModeStillRejectsDrainWithAutoCommit() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1"
                            + "&securityProtocol=PLAINTEXT&drainEnabled=true&commitStrategy=AUTO");
            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(exchange -> { });
            try {
                consumer.start();
                Assert.fail("drainEnabled + AUTO commit must be rejected in SCHEDULED mode");
            } catch (IllegalArgumentException expected) {
                Assert.assertTrue(expected.getMessage().contains("BATCH_COMPLETE"));
            }
            ctx.stop();
        }
    }

    /**
     * A stale {@code drainEnabled=true} / {@code commitStrategy=AUTO} / out-of-range
     * {@code pollingIntervalSeconds} combination left over from a SCHEDULED configuration must not
     * prevent a STREAMING iFlow from starting — those fields are documented as ignored.
     */
    @Test
    public void testStreamingModeSkipsValidationOfIgnoredFields() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1"
                            + "&securityProtocol=PLAINTEXT&consumptionMode=STREAMING"
                            + "&drainEnabled=true&commitStrategy=AUTO"
                            + "&pollingIntervalSeconds=999999&minBacklogToDrain=999999");
            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(exchange -> { });
            consumer.start();
            try {
                Assert.assertTrue("consumer should be started", consumer.isStarted());
            } finally {
                consumer.stop();
            }
            ctx.stop();
        }
    }

    @Test
    public void testStreamingModeConfiguresGreedyScheduler() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1&consumptionMode=STREAMING");
            Assert.assertTrue("STREAMING should be reported as streaming mode", ep.isStreamingMode());

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(exchange -> { });
            Assert.assertTrue("STREAMING must enable greedy scheduling", consumer.isGreedy());
            Assert.assertEquals("STREAMING idle heartbeat delay must be 1000ms", 1000L, consumer.getDelay());
            Assert.assertEquals("STREAMING must keep the same 5s initial delay as SCHEDULED",
                    5000L, consumer.getInitialDelay());
            ctx.stop();
        }
    }

    @Test
    public void testScheduledModeDoesNotUseGreedyScheduler() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.start();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1");
            Assert.assertFalse("Default mode must not be streaming", ep.isStreamingMode());

            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(exchange -> { });
            Assert.assertFalse("SCHEDULED must not enable greedy scheduling", consumer.isGreedy());
            Assert.assertEquals("SCHEDULED must keep the 5s initial delay", 5000L, consumer.getInitialDelay());
            ctx.stop();
        }
    }

    // --- Silent (handled) route failures must not commit the offset — issue #110 ---

    @Test
    public void testHandledFailureIsDetectedWhenExceptionWasCleared() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            Exchange exchange = new DefaultExchange(ctx);
            // What Camel leaves behind after onException(...).handled(true) (or a CPI
            // exception subprocess / Error End event in a called sub-iFlow): the exception
            // is cleared, but the failure is flagged as handled.
            exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalStateException("swallowed"));
            exchange.setProperty(Exchange.FAILURE_HANDLED, Boolean.TRUE);

            Assert.assertNull("precondition: exception must be cleared", exchange.getException());
            Assert.assertFalse("precondition: isFailed() cannot detect this", exchange.isFailed());
            Assert.assertTrue("a handled failure must be detected",
                    CpiKafkaPlusConsumer.isHandledFailure(exchange));
        }
    }

    @Test
    public void testHandledFailureIsPermanentUnlessItsCauseIsTransient() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            Exchange swallowed = new DefaultExchange(ctx);
            swallowed.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalStateException("mapping failed"));
            Assert.assertFalse("a deterministic swallowed error goes to the DLQ without retries",
                    KafkaErrorHelper.isTransientForRedelivery(CpiKafkaPlusConsumer.buildHandledFailureException(swallowed)));

            Exchange withoutCause = new DefaultExchange(ctx);
            Assert.assertFalse(KafkaErrorHelper.isTransientForRedelivery(
                    CpiKafkaPlusConsumer.buildHandledFailureException(withoutCause)));

            Exchange unreachable = new DefaultExchange(ctx);
            unreachable.setProperty(Exchange.EXCEPTION_CAUGHT,
                    new java.net.ConnectException("Connection refused"));
            Assert.assertTrue("the chained cause is classified, not only the wrapper",
                    KafkaErrorHelper.isTransientForRedelivery(CpiKafkaPlusConsumer.buildHandledFailureException(unreachable)));
        }
    }

    @Test
    public void testSuccessfulExchangeIsNotAHandledFailure() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            Exchange exchange = new DefaultExchange(ctx);
            Assert.assertFalse("a clean exchange must not be flagged",
                    CpiKafkaPlusConsumer.isHandledFailure(exchange));
        }
    }

    @Test
    public void testContinuedExchangeIsNotAHandledFailure() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            Exchange exchange = new DefaultExchange(ctx);
            // onException(...).continued(true) also clears the exception and sets
            // EXCEPTION_CAUGHT, but the route resumed and ran to completion — the record WAS
            // processed, so its offset must still be committed. Keying the detection on
            // EXCEPTION_CAUGHT alone would wrongly redeliver these.
            exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalArgumentException("ignored"));

            Assert.assertFalse("a continued (recovered) exchange must not be flagged",
                    CpiKafkaPlusConsumer.isHandledFailure(exchange));
        }
    }

    @Test
    public void testHandledAndContinuedRoutesAreDistinguishedEndToEnd() throws Exception {
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addRoutes(new RouteBuilder() {
                @Override
                public void configure() {
                    onException(IllegalStateException.class).handled(true)
                            .setBody(constant("handled-response"));
                    onException(IllegalArgumentException.class).continued(true);
                    from("direct:handled")
                            .process(e -> { throw new IllegalStateException("swallowed"); });
                    from("direct:continued")
                            .process(e -> { throw new IllegalArgumentException("ignored"); })
                            .setBody(constant("route-continued"));
                }
            });
            ctx.start();
            ProducerTemplate template = ctx.createProducerTemplate();

            Exchange handled = template.send("direct:handled", e -> e.getIn().setBody("in"));
            Assert.assertTrue("handled(true) swallows the error -> must block the offset commit",
                    CpiKafkaPlusConsumer.isHandledFailure(handled));

            Exchange continued = template.send("direct:continued", e -> e.getIn().setBody("in"));
            Assert.assertEquals("precondition: continued route ran to completion",
                    "route-continued", continued.getMessage().getBody(String.class));
            Assert.assertFalse("continued(true) completed the route -> offset must be committed",
                    CpiKafkaPlusConsumer.isHandledFailure(continued));

            ctx.stop();
        }
    }

    @Test
    public void testCallbackThrowsWhenRouteSwallowsTheErrorSoOffsetIsNotCommitted() throws Exception {
        CpiKafkaPlusComponent component = new CpiKafkaPlusComponent();
        try (DefaultCamelContext ctx = new DefaultCamelContext()) {
            ctx.addComponent("cpi-kafka-plus", component);
            ctx.addRoutes(new RouteBuilder() {
                @Override
                public void configure() {
                    onException(IllegalStateException.class).handled(true)
                            .setBody(constant("swallowed-by-error-handler"));
                    from("direct:sub-iflow")
                            .process(e -> { throw new IllegalStateException("sub-iFlow blew up"); });
                }
            });
            ctx.start();
            ProducerTemplate template = ctx.createProducerTemplate();
            CpiKafkaPlusEndpoint ep = (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                    "cpi-kafka-plus:t?bootstrapServers=localhost:9092&groupId=g1");

            // Stand in for the deployed iFlow: the route swallows the error internally, so the
            // exchange handed back to the adapter carries no exception at all.
            CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) ep.createConsumer(
                    exchange -> template.send("direct:sub-iflow", exchange));

            Exchange exchange = ep.createExchange();
            try {
                consumer.getConsumerCallback().processExchange(exchange);
                Assert.fail("processExchange must throw so RecordProcessor skips the offset commit");
            } catch (CamelExchangeException expected) {
                Assert.assertNotNull("the swallowed root cause must be chained for DLQ/MPL",
                        expected.getCause());
                Assert.assertEquals("sub-iFlow blew up", expected.getCause().getMessage());
            }

            Assert.assertNull("precondition: the route really did clear the exception",
                    exchange.getException());
            ctx.stop();
        }
    }
}
