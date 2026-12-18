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

import static org.awaitility.Awaitility.await;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.testcontainers.kafka.KafkaContainer;

import io.confluent.kafka.serializers.KafkaAvroSerializer;

/**
 * The acceptance criteria of the consumer group protocol (KIP-848, issue #326) with the real sender
 * against real brokers: Kafka 3.9 (the shared Confluent 7.9.5 container), Kafka 4.0 and Kafka 4.4.
 * Members that should run the consumer protocol are held on it with {@link AdapterMember}, because
 * the ITs build their endpoints with Group Protocol = Classic by default; members that stand for a
 * running Classic group are held on Classic.
 *
 * <p>Tests share one Kafka 4.4 broker with {@link KafkaTestInfrastructure#FAST_GROUP_TIMEOUTS}
 * (consumer-group session 10 s, heartbeat 2 s) and use their own topic and group; brokers whose
 * configuration differs ({@code group.version=0}, {@code group.consumer.migration.policy=disabled})
 * are separate. Measurements are printed as lines starting with {@code CONSUMER-PROTOCOL-IT |}.
 */
public class ConsumerGroupProtocolIT {

    private static final String DIAG = "[CPI-KAFKA-PLUS-DIAG]";
    private static final String FALLBACK = "consumer.groupProtocol.fallback";
    private static final String SELECTED = "consumer.groupProtocol.selected";
    /** The cooldown line of {@code handleFencedInstanceIdFailure}. */
    private static final Pattern COOLDOWN = Pattern.compile("Cooling down for (\\d+)ms");
    /** {@code CpiKafkaPlusConsumer.POLL_DRAIN_TIMEOUT_MS}: how long doStop() waits for a running poll. */
    private static final long POLL_DRAIN_TIMEOUT_MS = 15_000L;

    private static final Map<String, KafkaContainer> BROKERS = new LinkedHashMap<>();
    private static DefaultCamelContext ctx;
    private static LogCapture.Tee log;

    @BeforeClass
    public static void setUp() throws Exception {
        KafkaTestInfrastructure.requireDockerAvailable();
        log = LogCapture.tee(DIAG);
        ctx = new DefaultCamelContext();
        ctx.addComponent("cpi-kafka-plus", new CpiKafkaPlusComponent());
        ctx.start();
    }

    @AfterClass
    public static synchronized void tearDown() throws Exception {
        try {
            if (ctx != null) {
                ctx.stop();
            }
        } finally {
            for (KafkaContainer container : BROKERS.values()) {
                container.stop();
            }
            BROKERS.clear();
            if (log != null) {
                log.close();
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Delivery and commit under the consumer protocol
    // ------------------------------------------------------------------------------------------

    @Test
    public void twoStaticMembersConsumeAndCommitUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("two");
        String group = group("two");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        AdapterMember a = consumerMember(endpoint, group + "-a", deliveries.processor("a"));
        AdapterMember b = consumerMember(endpoint, group + "-b", deliveries.processor("b"));
        try (Admin admin = admin(bootstrap)) {
            a.start();
            b.start();
            // Both members own one partition in a settled group before any record exists, so each
            // member's share comes from its own partition.
            ConsumerGroupDescription description = await().atMost(Duration.ofSeconds(60))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> describe(admin, group), d -> d.groupState() == GroupState.STABLE
                            && d.members().size() == 2 && partitionCounts(d).equals(List.of(1, 1)));
            produce(bootstrap, topic, 0, "p0", 10);
            produce(bootstrap, topic, 1, "p1", 10);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 20 && lag(admin, group, topic, 2) == 0);
            ConsumerGroupDescription after = describe(admin, group);
            report("twoStaticMembers", "group when stable " + summary(description) + "; after the records "
                    + summary(after) + "; deliveries " + deliveries.perMember() + "; a " + a.rebalances + "; b "
                    + b.rebalances);

            Assert.assertEquals(GroupType.CONSUMER, description.type());
            Assert.assertEquals(new HashSet<>(List.of(a.instanceId, b.instanceId)), instanceIds(description));
            Assert.assertEquals(deliveries.toString(), 20, deliveries.total());
            Assert.assertEquals("every record exactly once", Collections.emptyMap(), deliveries.duplicates());
            Assert.assertTrue("both members consumed: " + deliveries.perMember(),
                    deliveries.count("a") > 0 && deliveries.count("b") > 0);
            Assert.assertEquals("the assignment stayed as it was: " + summary(after), partitionsOf(description),
                    partitionsOf(after));
            Assert.assertEquals(0, lag(admin, group, topic, 2));
            Assert.assertEquals(GroupProtocol.CONSUMER, a.currentGroupProtocol());
            Assert.assertEquals(GroupProtocol.CONSUMER, b.currentGroupProtocol());
            Assert.assertEquals(List.of("consumer"), selected(group, a.instanceId));
            Assert.assertEquals(List.of("consumer"), selected(group, b.instanceId));
        } finally {
            stopAll(b, a);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fallback to Classic
    // ------------------------------------------------------------------------------------------

    @Test
    public void fallsBackAndConsumesOnKafka39() throws Exception {
        KafkaTestInfrastructure.startKafka();
        fallsBackAndConsumes("fallsBackAndConsumesOnKafka39", KafkaTestInfrastructure.getBootstrapServers());
    }

    @Test
    public void fallsBackWhenGroupVersionIsZero() throws Exception {
        fallsBackAndConsumes("fallsBackWhenGroupVersionIsZero", broker44GroupVersionZero());
    }

    private void fallsBackAndConsumes(String test, String bootstrap) throws Exception {
        String topic = topic("fb");
        String group = group("fb");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "fb", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        AdapterMember member = consumerMember(endpoint, group + "-m", deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            long startedAt = System.currentTimeMillis();
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 5 && lag(admin, group, topic, 1) == 0);
            List<String> fallbacks = lines(group, FALLBACK);
            report(test, "first delivery after " + (deliveries.firstAt() - startedAt) + " ms, fallback "
                    + fallbacks + ", group " + summary(describe(admin, group)));

            Assert.assertEquals(GroupProtocol.CLASSIC, member.currentGroupProtocol());
            Assert.assertEquals(String.join("\n", fallbacks), 1, fallbacks.size());
            Assert.assertTrue(fallbacks.get(0), fallbacks.get(0).contains(
                    "reason='the cluster does not support the consumer group protocol (KIP-848)' "
                    + "exception=org.apache.kafka.common.errors.UnsupportedVersionException"));
            Assert.assertEquals(List.of("consumer", "classic"), selected(group, member.instanceId));
            Assert.assertEquals("a fallback is no failed poll", Collections.emptyList(), lines(group, "poll: FAILED"));
            Assert.assertEquals(5, deliveries.total());
            Assert.assertEquals(Collections.emptyMap(), deliveries.duplicates());
            Assert.assertEquals(GroupType.CLASSIC, describe(admin, group).type());
        } finally {
            stopAll(member);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Online migration of a running Classic group
    // ------------------------------------------------------------------------------------------

    @Test
    public void migrationAllowedKeepsDeliveringAcrossUpgrade() throws Exception {
        String bootstrap = broker44();
        String topic = topic("upg");
        String group = group("upg");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        produce(bootstrap, topic, 0, "a", 5);
        produce(bootstrap, topic, 1, "a", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        // Held on Classic: the default is the consumer protocol, and this member stands for the running Classic group.
        AdapterMember classic = AdapterMember.scheduled(endpoint, group + "-classic", deliveries.processor("classic"),
                GroupProtocol.CLASSIC, Collections.<String, Object>emptyMap());
        AdapterMember consumer = consumerMember(endpoint, group + "-consumer", deliveries.processor("consumer"));
        try (Admin admin = admin(bootstrap)) {
            classic.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 10 && lag(admin, group, topic, 2) == 0);
            Assert.assertEquals(GroupType.CLASSIC, describe(admin, group).type());

            long upgradeAt = System.currentTimeMillis();
            consumer.start();
            // Records that arrive while the group is converted.
            produce(bootstrap, topic, 0, "b", 10);
            produce(bootstrap, topic, 1, "b", 10);
            ConsumerGroupDescription upgraded = await().atMost(Duration.ofSeconds(60))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> describe(admin, group), d -> d.type() == GroupType.CONSUMER
                            && d.members().size() == 2
                            && d.members().stream().allMatch(m -> !m.assignment().topicPartitions().isEmpty()));
            long upgradedAfterMs = System.currentTimeMillis() - upgradeAt;
            produce(bootstrap, topic, 0, "c", 10);
            produce(bootstrap, topic, 1, "c", 10);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 50 && lag(admin, group, topic, 2) == 0);
            report("migrationAllowed", "both members owning a partition " + upgradedAfterMs + " ms after the "
                    + "consumer member started; group " + summary(upgraded) + "; deliveries " + deliveries.perMember()
                    + "; classic " + classic.rebalances + "; consumer " + consumer.rebalances);

            Assert.assertEquals(deliveries.toString(), 50, deliveries.total());
            Assert.assertEquals("no record delivered twice", Collections.emptyMap(), deliveries.duplicates());
            Assert.assertEquals("lag", 0, lag(admin, group, topic, 2));
            Assert.assertTrue(deliveries.perMember().toString(), deliveries.count("consumer") > 0);
            Assert.assertTrue(deliveries.perMember().toString(), deliveries.count("classic") > 10);
            Assert.assertEquals(GroupProtocol.CONSUMER, consumer.currentGroupProtocol());
            Assert.assertEquals(Collections.emptyList(), lines(group, FALLBACK));
            Assert.assertEquals(Collections.emptyList(), classic.lost);
        } finally {
            stopAll(consumer, classic);
        }
    }

    @Test
    public void migrationDeniedFallsBackOn_4_0_And_4_4() throws Exception {
        migrationDenied(KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Disabled());
        migrationDenied(KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Disabled());
    }

    /**
     * A member that already joined the Classic group is never the one that falls back: it logs no
     * fallback, is not rebuilt and keeps consuming, while the new member falls back and joins.
     */
    private void migrationDenied(String image, String bootstrap) throws Exception {
        String topic = topic("deny");
        String group = group("deny");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        produce(bootstrap, topic, 0, "a", 5);
        produce(bootstrap, topic, 1, "a", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        // Held on Classic: the default is the consumer protocol, and this member stands for the running Classic group.
        AdapterMember classic = AdapterMember.scheduled(endpoint, group + "-classic", deliveries.processor("classic"),
                GroupProtocol.CLASSIC, Collections.<String, Object>emptyMap());
        AdapterMember consumer = consumerMember(endpoint, group + "-consumer", deliveries.processor("consumer"));
        try (Admin admin = admin(bootstrap)) {
            classic.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 10 && lag(admin, group, topic, 2) == 0);

            consumer.start();
            ConsumerGroupDescription joined = await().atMost(Duration.ofSeconds(90))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> describe(admin, group), d -> d.members().size() == 2
                            && d.members().stream().allMatch(m -> !m.assignment().topicPartitions().isEmpty()));
            produce(bootstrap, topic, 0, "b", 10);
            produce(bootstrap, topic, 1, "b", 10);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 30 && lag(admin, group, topic, 2) == 0);
            List<String> fallbacks = lines(group, FALLBACK);
            report("migrationDenied " + image, "group " + summary(joined) + "; fallback " + fallbacks
                    + "; deliveries " + deliveries.perMember());

            Assert.assertEquals(String.join("\n", fallbacks), 1, fallbacks.size());
            Assert.assertTrue(fallbacks.get(0), fallbacks.get(0).contains(
                    "reason='the broker does not upgrade the classic group to the consumer group protocol' "
                    + "exception=org.apache.kafka.common.errors.GroupIdNotFoundException"));
            Assert.assertTrue(fallbacks.get(0), fallbacks.get(0).contains("online upgrade is disabled"));
            Assert.assertEquals(GroupProtocol.CLASSIC, consumer.currentGroupProtocol());
            Assert.assertEquals(List.of("consumer", "classic"), selected(group, consumer.instanceId));
            Assert.assertEquals("a fallback is no failed poll", Collections.emptyList(), lines(group, "poll: FAILED"));
            // The member that was already assigned: one client for the whole test, no fallback.
            Assert.assertEquals(List.of("classic"), selected(group, classic.instanceId));
            Assert.assertEquals(GroupType.CLASSIC, joined.type());
            Assert.assertEquals(deliveries.toString(), 30, deliveries.total());
            Assert.assertEquals(Collections.emptyMap(), deliveries.duplicates());
            Assert.assertTrue(deliveries.perMember().toString(), deliveries.count("consumer") > 0);
            Assert.assertTrue(deliveries.perMember().toString(), deliveries.count("classic") > 10);
        } finally {
            stopAll(consumer, classic);
        }
    }

    /**
     * The other refusals of the online upgrade fall back as well (review of #329): here the running
     * Classic group has two members and the broker allows one per consumer group, so it answers the
     * consumer-protocol joiner with {@code GroupIdNotFoundException} "Cannot upgrade classic group
     * &lt;g&gt; to consumer group because the group size exceeds the consumer group maximum size.",
     * under the default migration policy. Up to the review this was a fatal group error that rebuilt
     * the client on the consumer protocol, in a loop, without ever joining.
     */
    @Test
    public void oversizedClassicGroupFallsBack_4_4() throws Exception {
        String bootstrap = broker44ConsumerMaxSizeOne();
        String topic = topic("oversize");
        String group = group("oversize");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 3);
        for (int partition = 0; partition < 3; partition++) {
            produce(bootstrap, topic, partition, "a", 4);
        }
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        AdapterMember classicA = AdapterMember.scheduled(endpoint, group + "-classic-a",
                deliveries.processor("classic-a"), GroupProtocol.CLASSIC, Collections.<String, Object>emptyMap());
        AdapterMember classicB = AdapterMember.scheduled(endpoint, group + "-classic-b",
                deliveries.processor("classic-b"), GroupProtocol.CLASSIC, Collections.<String, Object>emptyMap());
        AdapterMember consumer = consumerMember(endpoint, group + "-consumer", deliveries.processor("consumer"));
        try (Admin admin = admin(bootstrap)) {
            classicA.start();
            classicB.start();
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 12 && lag(admin, group, topic, 3) == 0
                            && describe(admin, group).members().size() == 2);

            consumer.start();
            ConsumerGroupDescription joined = await().atMost(Duration.ofSeconds(90))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> describe(admin, group), d -> d.members().size() == 3
                            && d.members().stream().allMatch(m -> !m.assignment().topicPartitions().isEmpty()));
            for (int partition = 0; partition < 3; partition++) {
                produce(bootstrap, topic, partition, "b", 10);
            }
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 42 && lag(admin, group, topic, 3) == 0);
            List<String> fallbacks = lines(group, FALLBACK);
            report("oversizedClassicGroup", "group " + summary(joined) + "; fallback " + fallbacks
                    + "; deliveries " + deliveries.perMember());

            Assert.assertEquals(String.join("\n", fallbacks), 1, fallbacks.size());
            Assert.assertTrue(fallbacks.get(0), fallbacks.get(0).contains(
                    "reason='the broker does not upgrade the classic group to the consumer group protocol' "
                    + "exception=org.apache.kafka.common.errors.GroupIdNotFoundException"));
            Assert.assertTrue(fallbacks.get(0), fallbacks.get(0).contains(
                    "because the group size exceeds the consumer group maximum size"));
            Assert.assertEquals(Collections.emptyList(), lines(group, "consumer.groupProtocol.clientFailed"));
            Assert.assertEquals(GroupProtocol.CLASSIC, consumer.currentGroupProtocol());
            Assert.assertEquals(List.of("consumer", "classic"), selected(group, consumer.instanceId));
            Assert.assertEquals("a fallback is no failed poll", Collections.emptyList(), lines(group, "poll: FAILED"));
            Assert.assertEquals(GroupType.CLASSIC, joined.type());
            Assert.assertEquals(deliveries.toString(), 42, deliveries.total());
            Assert.assertEquals(Collections.emptyMap(), deliveries.duplicates());
            Assert.assertTrue(deliveries.perMember().toString(), deliveries.count("consumer") > 0);
        } finally {
            stopAll(consumer, classicB, classicA);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Handoff and lost partitions
    // ------------------------------------------------------------------------------------------

    @Test
    public void handoffDuringLongExchangeDoesNotRedeliver() throws Exception {
        Handoff consumerProtocol = handoff(GroupProtocol.CONSUMER);
        report("handoff consumer", consumerProtocol.toString());
        Assert.assertEquals(consumerProtocol.deliveries.toString(), 10, consumerProtocol.deliveries.total());
        Assert.assertEquals("delivery count per offset", Collections.emptyMap(),
                consumerProtocol.deliveries.duplicates());
        Assert.assertEquals("committed offsets", 0, consumerProtocol.lag);
        Assert.assertEquals(GroupType.CONSUMER, consumerProtocol.groupType);
        Assert.assertFalse("A gives a partition up by a revoke: " + consumerProtocol.a.rebalances,
                consumerProtocol.a.revoked.isEmpty());
        Assert.assertEquals("A loses nothing: " + consumerProtocol.a.rebalances, Collections.emptyList(),
                consumerProtocol.a.lost);
        Assert.assertTrue(consumerProtocol.deliveries.perMember().toString(),
                consumerProtocol.deliveries.count("b") > 0);

        // Reference value only: the same run under Classic.
        try {
            report("handoff classic (reference, not asserted)", handoff(GroupProtocol.CLASSIC).toString());
        } catch (Throwable t) {
            report("handoff classic (reference, not asserted)", "failed: " + t);
        }
    }

    /**
     * Member A is in a 15 s exchange, longer than the broker's 10 s consumer-group session, with the
     * adapter's own {@code max.poll.interval.ms}; member B joins meanwhile. The 15 s hold is the
     * scenario itself, so it is a fixed sleep, not a wait for a condition.
     */
    private Handoff handoff(GroupProtocol protocol) throws Exception {
        String bootstrap = broker44();
        String topic = topic("handoff");
        String group = group("handoff");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        produce(bootstrap, topic, 0, "r", 5);
        produce(bootstrap, topic, 1, "r", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Map.of("maxPollRecords", "1"));
        Handoff result = new Handoff(protocol);
        CountDownLatch inSlowExchange = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        Processor slow = result.deliveries.processor("a", () -> {
            if (first.compareAndSet(true, false)) {
                inSlowExchange.countDown();
                Thread.sleep(15_000L);
            }
        });
        // Forced either way: the Classic reference run must not take the consumer-protocol default.
        GroupProtocol forced = protocol;
        result.a = AdapterMember.scheduled(endpoint, group + "-a", slow, forced, Collections.<String, Object>emptyMap());
        result.b = AdapterMember.scheduled(endpoint, group + "-b", result.deliveries.processor("b"), forced,
                Collections.<String, Object>emptyMap());
        try (Admin admin = admin(bootstrap)) {
            result.a.start();
            Assert.assertTrue("A reached the slow exchange", inSlowExchange.await(60, TimeUnit.SECONDS));
            long bStartedAt = System.currentTimeMillis();
            result.b.start();
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(500))
                    .until(() -> result.deliveries.total() >= 10 && lag(admin, group, topic, 2) == 0);
            result.bFirstDeliveryAfterMs = result.deliveries.firstAt("b") - bStartedAt;
            result.lag = lag(admin, group, topic, 2);
            ConsumerGroupDescription description = describe(admin, group);
            result.groupType = description.type();
            result.group = summary(description);
            return result;
        } finally {
            stopAll(result.b, result.a);
        }
    }

    private static final class Handoff {
        final GroupProtocol protocol;
        final Deliveries deliveries = new Deliveries();
        AdapterMember a;
        AdapterMember b;
        long bFirstDeliveryAfterMs = -1;
        long lag = -1;
        GroupType groupType;
        String group;

        Handoff(GroupProtocol protocol) {
            this.protocol = protocol;
        }

        @Override
        public String toString() {
            return protocol + ": B's first delivery " + bFirstDeliveryAfterMs + " ms after B started; deliveries "
                    + deliveries.perMember() + "; duplicates " + deliveries.duplicates() + "; lag " + lag
                    + "; A " + a.rebalances + "; B " + b.rebalances + "; group " + group;
        }
    }

    @Test
    public void lostPartitionsAreDroppedNotCommitted() throws Exception {
        String bootstrap = broker44();
        String topic = topic("lost");
        String group = group("lost");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "r", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Map.of("maxPollRecords", "1"));
        Deliveries deliveries = new Deliveries();
        CountDownLatch inSlowExchange = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        Processor slow = deliveries.processor("a", () -> {
            if (first.compareAndSet(true, false)) {
                inSlowExchange.countDown();
                // Held until B has taken the partition over and committed everything, capped.
                release.await(120, TimeUnit.SECONDS);
            }
        });
        // A small max.poll.interval.ms: A's exchange outlasts it and the client leaves the group.
        AdapterMember a = AdapterMember.scheduled(endpoint, group + "-a", slow, GroupProtocol.CONSUMER,
                Map.of(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 6_000));
        AdapterMember b = consumerMember(endpoint, group + "-b", deliveries.processor("b"));
        TopicPartition partition = new TopicPartition(topic, 0);
        List<Long> committedHistory = new CopyOnWriteArrayList<>();
        AtomicBoolean sampling = new AtomicBoolean(true);
        Thread sampler = null;
        try (Admin admin = admin(bootstrap)) {
            a.start();
            Assert.assertTrue("A reached the slow exchange", inSlowExchange.await(60, TimeUnit.SECONDS));
            b.start();
            sampler = new Thread(() -> {
                while (sampling.get()) {
                    try {
                        committedHistory.add(committed(admin, group).getOrDefault(partition, -1L));
                        Thread.sleep(200L);
                    } catch (InterruptedException e) {
                        return;
                    } catch (Exception e) {
                        // a failed sample is no evidence either way
                    }
                }
            }, "lost-sampler");
            sampler.start();
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(200))
                    .until(() -> committed(admin, group).getOrDefault(partition, -1L) == 5L);
            release.countDown();
            // A commits the record it held right after the exchange, and its next poll reports the loss.
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).until(() -> !a.lost.isEmpty());
            // A few more samples after the loss.
            Thread.sleep(2_000L);
            sampling.set(false);
            sampler.join(10_000L);
            long finalCommitted = committed(admin, group).getOrDefault(partition, -1L);
            report("lostPartitions", "deliveries " + deliveries.perOffset() + "; A " + a.rebalances + "; B "
                    + b.rebalances + "; committed samples " + compress(committedHistory) + "; final " + finalCommitted
                    + "; A's commit lines " + lines(group, "commit"));

            Assert.assertEquals("A's partition is lost, not revoked: " + a.rebalances, List.of(partition),
                    new ArrayList<>(new HashSet<>(a.lost)));
            Assert.assertFalse("not revoked: " + a.rebalances, a.revoked.contains(partition));
            Assert.assertEquals("the new owner gets the held record again", List.of("a", "b"),
                    deliveries.membersOf(0, 0L));
            for (long offset = 1; offset < 5; offset++) {
                Assert.assertEquals("offset " + offset, List.of("b"), deliveries.membersOf(0, offset));
            }
            Assert.assertEquals("no stale commit from A", 5L, finalCommitted);
            assertNonDecreasing(committedHistory);
        } finally {
            release.countDown();
            sampling.set(false);
            if (sampler != null) {
                sampler.interrupt();
            }
            stopAll(b, a);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Keep-alive polls
    // ------------------------------------------------------------------------------------------

    /**
     * Counterpart of {@code KeepAlivePollIT.keepAlivePollDoesNotConsumeOrCommit}, ticks on this thread:
     * keep-alive polls neither deliver nor commit (first member, then a fresh one), and they skip
     * nothing (the next emit of the same client delivers what they had fetched and rewound).
     */
    @Test
    public void keepAlivePollsNeitherDeliverNorSkipUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("keepalive");
        String group = group("keepalive");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        KafkaTestInfrastructure.produceStringMessages(bootstrap, topic, List.of("k1", "k2"), List.of("v1", "v2"));
        // Long emit interval: after the first emit every further tick is a keep-alive poll.
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Map.of("pollingIntervalSeconds", "3600"));

        Deliveries first = new Deliveries();
        AdapterMember consumer1 = manualMember(endpoint, group + "-1", first.processor("1"));
        try (Admin admin = admin(bootstrap)) {
            consumer1.start();
            // Each tick is made an emit: the first one can return before the join completed.
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        consumer1.forceNextEmit();
                        consumer1.poll();
                        return first.total() >= 2;
                    });
            Assert.assertEquals("the first emit consumes both records", 2, first.total());
            Assert.assertEquals(GroupType.CONSUMER, describe(admin, group).type());

            // Two records after the emit; the next ticks are keep-alive polls and must not consume them.
            KafkaTestInfrastructure.produceStringMessages(bootstrap, topic, List.of("k3", "k4"), List.of("v3", "v4"));
            int[] keepAlivePolls = {0};
            await().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(200))
                    .until(() -> consumer1.poll() == 0 && ++keepAlivePolls[0] >= 6);
            Assert.assertEquals("a keep-alive poll must not consume records", 2, first.total());
            Assert.assertEquals("a keep-alive poll must not commit", Long.valueOf(2L),
                    committed(admin, group).get(new TopicPartition(topic, 0)));
            Assert.assertEquals(GroupProtocol.CONSUMER, consumer1.currentGroupProtocol());
        } finally {
            stopAll(consumer1);
        }

        // A fresh member of the same group still sees k3/k4: the keep-alive polls neither committed
        // nor moved the committed position.
        Deliveries second = new Deliveries();
        AdapterMember consumer2 = manualMember(endpoint, group + "-2", second.processor("2"));
        try (Admin admin = admin(bootstrap)) {
            consumer2.start();
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        consumer2.forceNextEmit();
                        consumer2.poll();
                        return second.total() >= 2;
                    });
            Assert.assertEquals("the new member sees exactly the 2 records not consumed", List.of("v3", "v4"),
                    second.values());

            // No skip: records that arrive between two emits, fetched and rewound by the keep-alive
            // polls, all come with the next emit of the same client. Committing nothing, a missing
            // rewind would not show in the group's offsets, only here.
            TopicPartition partition = new TopicPartition(topic, 0);
            long positionBefore = consumer2.client().position(partition);
            KafkaTestInfrastructure.produceStringMessages(bootstrap, topic, List.of("k5", "k6"), List.of("v5", "v6"));
            int[] keepAlivePolls = {0};
            await().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(200))
                    .until(() -> consumer2.poll() == 0 && ++keepAlivePolls[0] >= 6);
            Assert.assertEquals("a keep-alive poll must not consume records", 2, second.total());
            Assert.assertEquals("keep-alive polls leave the position where the last emit ended", positionBefore,
                    consumer2.client().position(partition));
            // Emit ticks, without waiting out the 3600 s interval. Each tick is made an emit, because one
            // fetch need not return both records and an emit restarts the interval.
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        consumer2.forceNextEmit();
                        consumer2.poll();
                        return second.total() >= 4;
                    });
            Assert.assertEquals("the next emit delivers exactly the records the keep-alive polls rewound",
                    List.of("v3", "v4", "v5", "v6"), second.values());
            Assert.assertEquals(Collections.emptyMap(), second.duplicates());
            await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(200))
                    .until(() -> Long.valueOf(6L).equals(committed(admin, group).get(partition)));
            Assert.assertEquals(GroupProtocol.CONSUMER, consumer2.currentGroupProtocol());
        } finally {
            stopAll(consumer2);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Restarts with the same static id
    // ------------------------------------------------------------------------------------------

    @Test
    public void cleanRestartWithSameStaticIdRejoinsWithoutCooldown() throws Exception {
        String bootstrap = broker44();
        String topic = topic("clean");
        String group = group("clean");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "a", 3);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        String instanceId = group + "-m";
        AdapterMember member = consumerMember(endpoint, instanceId, deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                    .until(() -> deliveries.total() >= 3 && lag(admin, group, topic, 1) == 0);
            Assert.assertEquals(GroupType.CONSUMER, describe(admin, group).type());

            // 1) stop() and start() of the same consumer: doStop() closes the client.
            member.stop();
            String afterStop = summary(describe(admin, group));
            produce(bootstrap, topic, 0, "b", 3);
            int mark = lines(group, "").size();
            long restartedAt = System.currentTimeMillis();
            member.start();
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100))
                    .until(() -> deliveries.total() >= 6 && lag(admin, group, topic, 1) == 0);
            long restartMs = deliveries.at(3) - restartedAt;
            List<String> afterRestart = since(group, mark);
            ConsumerGroupDescription restarted = describe(admin, group);
            report("cleanRestart", "after stop: " + afterStop + "; first delivery " + restartMs
                    + " ms after start(); group " + summary(restarted));

            Assert.assertTrue("first delivery after the restart took " + restartMs + " ms", restartMs < 15_000L);
            assertNoStaticConflict(afterRestart);
            Assert.assertEquals(GroupProtocol.CONSUMER, member.currentGroupProtocol());
            Assert.assertEquals(GroupType.CONSUMER, restarted.type());
            Assert.assertEquals(Set.of(instanceId), instanceIds(restarted));
            member.stop();

            // 2) The rebuild of a reconnect: closeConsumerQuietly() on the polling thread, rebuilt by
            //    the next tick with the same id (ticks run on this thread to share it with the close).
            AdapterMember reconnecting = manualMember(endpoint, instanceId, deliveries.processor("m"));
            try {
                reconnecting.start();
                produce(bootstrap, topic, 0, "c", 2);
                await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100))
                        .until(() -> {
                            reconnecting.poll();
                            return deliveries.total() >= 8;
                        });
                reconnecting.closeForReconnect();
                produce(bootstrap, topic, 0, "d", 2);
                int reconnectMark = lines(group, "").size();
                long rebuiltAt = System.currentTimeMillis();
                await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100))
                        .until(() -> {
                            reconnecting.poll();
                            return deliveries.total() >= 10;
                        });
                long rebuildMs = deliveries.at(8) - rebuiltAt;
                ConsumerGroupDescription rebuilt = describe(admin, group);
                report("cleanRestart", "reconnect rebuild: first delivery " + rebuildMs + " ms after "
                        + "closeConsumerQuietly(); group " + summary(rebuilt));

                Assert.assertTrue("first delivery after the rebuild took " + rebuildMs + " ms", rebuildMs < 15_000L);
                assertNoStaticConflict(since(group, reconnectMark));
                Assert.assertEquals(Set.of(instanceId), instanceIds(rebuilt));
            } finally {
                stopAll(reconnecting);
            }
            Assert.assertEquals(deliveries.toString(), 10, deliveries.total());
            Assert.assertEquals(Collections.emptyMap(), deliveries.duplicates());
        } finally {
            stopAll(member);
        }
    }

    @Test
    public void uncleanRestartWithSameStaticIdIsBounded() throws Exception {
        String bootstrap = broker44();
        String topic = topic("unclean");
        String group = group("unclean");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "r", 3);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        String instanceId = group + "-m";
        AdapterMember member = consumerMember(endpoint, instanceId, deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            // The old incarnation: a client with the adapter's own consumer-protocol properties in a child
            // JVM that is killed, as a crashed node is: no leave heartbeat, no heartbeat at all. A close
            // in this JVM is no substitute, not even with CloseOptions REMAIN_IN_GROUP: a static member
            // then still sends its temporary leave (epoch -2), and the next incarnation takes over at once.
            Properties props = member.buildConsumerProperties();
            Assert.assertEquals("consumer", props.get(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
            Process old = CrashingMember.start(props, topic);
            try {
                CrashingMember.awaitAssigned(old, Duration.ofSeconds(60));
            } finally {
                old.destroyForcibly().waitFor(30, TimeUnit.SECONDS);
            }
            ConsumerGroupDescription orphaned = describe(admin, group);
            Assert.assertEquals("the old incarnation is still registered: " + summary(orphaned),
                    Set.of(instanceId), instanceIds(orphaned));
            Assert.assertTrue("and not as a temporary leave: " + summary(orphaned),
                    orphaned.members().iterator().next().memberEpoch().orElse(-1) > 0);

            int mark = lines(group, "").size();
            long startedAt = System.currentTimeMillis();
            member.start();
            await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(200))
                    .until(() -> deliveries.total() >= 3);
            long tookMs = deliveries.firstAt() - startedAt;
            List<String> cooldowns = since(group, mark).stream().filter(l -> COOLDOWN.matcher(l).find())
                    .collect(Collectors.toList());
            report("uncleanRestart", "group after the old incarnation went away: " + summary(orphaned)
                    + "; first delivery " + tookMs + " ms after start(); cooldown lines " + cooldowns);

            Assert.assertEquals(String.join("\n", cooldowns), 1, cooldowns.size());
            Assert.assertTrue(cooldowns.get(0), cooldowns.get(0).contains("UnreleasedInstanceIdException"));
            Matcher matcher = COOLDOWN.matcher(cooldowns.get(0));
            Assert.assertTrue(matcher.find());
            long cooldownMs = Long.parseLong(matcher.group(1));
            Assert.assertTrue("cooldown " + cooldownMs + " ms", cooldownMs >= 50_000L && cooldownMs <= 60_000L);
            Assert.assertTrue("first delivery " + tookMs + " ms after start, cooldown " + cooldownMs + " ms",
                    tookMs <= cooldownMs + 15_000L);
            Assert.assertEquals(GroupProtocol.CONSUMER, member.currentGroupProtocol());
            Assert.assertEquals(GroupType.CONSUMER, describe(admin, group).type());
        } finally {
            stopAll(member);
        }
    }

    /**
     * The reference for {@link #uncleanRestartWithSameStaticIdIsBounded} (review of #329): under the
     * classic protocol the broker replaces the static member that a killed worker left behind at the
     * next JoinGroup with the same {@code group.instance.id}, so the new incarnation delivers at once,
     * without a fencing and without a cooldown. Under the consumer protocol it waits one cooldown.
     */
    @Test
    public void uncleanRestartWithSameStaticIdUnderClassicTakesOverAtOnce() throws Exception {
        String bootstrap = broker44();
        String topic = topic("cunclean");
        String group = group("cunclean");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "r", 3);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        String instanceId = group + "-m";
        AdapterMember member = AdapterMember.scheduled(endpoint, instanceId, deliveries.processor("m"),
                GroupProtocol.CLASSIC, Collections.<String, Object>emptyMap());
        try (Admin admin = admin(bootstrap)) {
            Properties props = member.buildConsumerProperties();
            Assert.assertNotEquals("consumer", props.get(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
            Process old = CrashingMember.start(props, topic);
            try {
                CrashingMember.awaitAssigned(old, Duration.ofSeconds(60));
            } finally {
                old.destroyForcibly().waitFor(30, TimeUnit.SECONDS);
            }
            ConsumerGroupDescription orphaned = describe(admin, group);
            Assert.assertEquals("the old incarnation is still registered: " + summary(orphaned),
                    Set.of(instanceId), instanceIds(orphaned));

            int mark = lines(group, "").size();
            long startedAt = System.currentTimeMillis();
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200))
                    .until(() -> deliveries.total() >= 3);
            long tookMs = deliveries.firstAt() - startedAt;
            report("uncleanRestart classic", "group after the old incarnation went away: " + summary(orphaned)
                    + "; first delivery " + tookMs + " ms after start()");

            assertNoStaticConflict(since(group, mark));
            Assert.assertEquals(Collections.emptyList(), since(group, mark).stream()
                    .filter(l -> COOLDOWN.matcher(l).find()).collect(Collectors.toList()));
            Assert.assertTrue("first delivery " + tookMs + " ms after start", tookMs < 15_000L);
            Assert.assertEquals(GroupProtocol.CLASSIC, member.currentGroupProtocol());
        } finally {
            stopAll(member);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fatal group errors
    // ------------------------------------------------------------------------------------------

    /**
     * A fatal group error ends a consumer-protocol client for good: kafka-clients 4.4 throws it from
     * one poll, puts the member into its terminal FATAL state, and every later poll returns nothing.
     * Here the group of a joined member is deleted (finding #13 of the characterization): the
     * adapter rebuilds the client, which joins again and consumes records produced afterwards,
     * instead of reporting a healthy channel that consumes nothing.
     */
    @Test
    public void deletedGroupRebuildsTheClientAndConsumesAgain() throws Exception {
        String bootstrap = broker44();
        String topic = topic("gone");
        String group = group("gone");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        produce(bootstrap, topic, 0, "a", 3);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        Deliveries deliveries = new Deliveries();
        AdapterMember member = consumerMember(endpoint, group + "-m", deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 3 && lag(admin, group, topic, 1) == 0 && member.joinedOnce());
            KafkaConsumer<byte[], byte[]> first = member.client();

            // Both admin calls have to land between two heartbeats of the member (2 s); otherwise
            // the removed member rejoins first, the group is not empty, and the delete is retried.
            // Even after both landed, the member's next heartbeat can recreate the group without an
            // error; then the client is kept, no clientFailed line comes, and the round is repeated.
            List<String> steps = new ArrayList<>();
            boolean failedOver = false;
            long deletedAt = 0L;
            for (int round = 1; round <= 5 && !failedOver; round++) {
                boolean deleted = false;
                for (int attempt = 1; attempt <= 10 && !deleted; attempt++) {
                    try {
                        admin.removeMembersFromConsumerGroup(group, new RemoveMembersFromConsumerGroupOptions(
                                Collections.singletonList(new MemberToRemove(member.instanceId)))).all().get();
                        admin.deleteConsumerGroups(Collections.singletonList(group)).all().get();
                        steps.add("round " + round + " attempt " + attempt + ": removed and deleted");
                        deleted = true;
                        deletedAt = System.currentTimeMillis();
                    } catch (Exception e) {
                        steps.add("round " + round + " attempt " + attempt + ": " + e.getCause());
                        Thread.sleep(500L);
                    }
                }
                Assert.assertTrue("removeMembers + deleteConsumerGroups succeeded: " + steps, deleted);
                await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(250))
                        .until(() -> !lines(group, "consumer.groupProtocol.clientFailed").isEmpty()
                                || recreatedByTheSameClient(admin, group, member, first));
                if (lines(group, "consumer.groupProtocol.clientFailed").isEmpty()) {
                    // Give an error that comes with the recreated group one more heartbeat to arrive.
                    Thread.sleep(3_000L);
                }
                failedOver = !lines(group, "consumer.groupProtocol.clientFailed").isEmpty();
                if (!failedOver) {
                    steps.add("round " + round + ": the member recreated the group without an error");
                }
            }
            Assert.assertTrue("a delete ended the client: " + steps, failedOver);

            // The rebuilt client joins a new group and owns the partition again. Until it does, the
            // group does not exist and describing it fails.
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500)).ignoreExceptions()
                    .until(() -> describe(admin, group), d -> d.members().size() == 1
                            && !d.members().iterator().next().assignment().topicPartitions().isEmpty());
            long rejoinedAfterMs = System.currentTimeMillis() - deletedAt;
            produce(bootstrap, topic, 0, "b", 5);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.values().containsAll(List.of("b-v0", "b-v1", "b-v2", "b-v3", "b-v4")));
            List<String> failed = lines(group, "consumer.groupProtocol.clientFailed");
            report("deletedGroup", "admin steps " + steps + "; rejoined " + rejoinedAfterMs + " ms after the delete; "
                    + "clientFailed " + failed + "; selected " + selected(group, member.instanceId) + "; group "
                    + summary(describe(admin, group)) + "; rebalances " + member.rebalances);

            Assert.assertEquals(String.join("\n", failed), 1, failed.size());
            Assert.assertTrue(failed.get(0), failed.get(0).contains(
                    "exception=org.apache.kafka.common.errors.GroupIdNotFoundException"));
            Assert.assertTrue(failed.get(0), failed.get(0).contains("Consumer group " + group + " not found."));
            Assert.assertTrue("the first rebuild is immediate: " + failed.get(0),
                    failed.get(0).contains("attempt=1 nextRebuildInMs=0 "));
            Assert.assertNotSame("the client was rebuilt", first, member.client());
            Assert.assertEquals(List.of("consumer", "consumer"), selected(group, member.instanceId));
            Assert.assertEquals(GroupProtocol.CONSUMER, member.currentGroupProtocol());
            Assert.assertEquals(GroupType.CONSUMER, describe(admin, group).type());
            Assert.assertEquals(Collections.emptyList(), lines(group, FALLBACK));
        } finally {
            stopAll(member);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Error handling and commit strategies under the consumer protocol
    // ------------------------------------------------------------------------------------------

    /**
     * STREAMING with a DLQ: a record the integration flow fails on permanently (a poison pill) goes
     * to the DLQ at once, the records around it are delivered, and everything is committed.
     */
    @Test
    public void streamingRoutesAPoisonPillToTheDlqUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("poison");
        String dlqTopic = topic + "-dlq";
        String group = group("poison");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        KafkaTestInfrastructure.createTopic(bootstrap, dlqTopic, 1);
        Map<String, String> params = new LinkedHashMap<>();
        params.put("consumptionMode", "STREAMING");
        params.put("dlqEnabled", "true");
        params.put("dlqTopic", dlqTopic);
        params.put("dlqMaxRetries", "0");
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, params);
        Deliveries deliveries = new Deliveries();
        AdapterMember member = streamingMember(endpoint, group + "-m", deliveries.processor("m", () -> {
            if (deliveries.values().get(deliveries.total() - 1).startsWith("poison")) {
                throw new NullPointerException("poison pill");
            }
        }));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> member.joinedOnce() && describe(admin, group).members().size() == 1);
            produce(bootstrap, topic, 0, "good", 2);
            produce(bootstrap, topic, 0, "poison", 1);
            produce(bootstrap, topic, 0, "late", 2);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 5 && lag(admin, group, topic, 1) == 0);
            List<ConsumerRecord<String, String>> dlq = readAll(bootstrap, dlqTopic, 1, 30_000L);
            report("streamingPoisonPill", "deliveries " + deliveries.values() + "; dlq " + dlq.size() + "; group "
                    + summary(describe(admin, group)));

            Assert.assertEquals(List.of("good-v0", "good-v1", "poison-v0", "late-v0", "late-v1"), deliveries.values());
            Assert.assertEquals(1, dlq.size());
            Assert.assertEquals("poison-v0", dlq.get(0).value());
            Assert.assertEquals("PERMANENT", header(dlq.get(0), "CpiKafkaPlusDlqErrorType"));
            Assert.assertEquals("2", header(dlq.get(0), "CpiKafkaPlusDlqOriginalOffset"));
            Assert.assertEquals(Long.valueOf(5L), committed(admin, group).get(new TopicPartition(topic, 0)));
            assertStayedOnTheConsumerProtocol(admin, group, member);
        } finally {
            stopAll(member);
        }
    }

    /**
     * STREAMING with a DLQ and Avro through the Schema Registry: a record that cannot be
     * deserialized (a poison pill between two Avro records) goes to the DLQ as a deserialization
     * failure, and the consumer goes on past it. The registry runs next to the shared Confluent
     * broker; the records are on the 4.4 broker.
     */
    @Test
    public void streamingRoutesAnUndeserializableRecordToTheDlqUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        KafkaTestInfrastructure.startKafkaWithSchemaRegistry();
        String registryUrl = KafkaTestInfrastructure.getSchemaRegistryUrl();
        String topic = topic("avropoison");
        String dlqTopic = topic + "-dlq";
        String group = group("avropoison");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        KafkaTestInfrastructure.createTopic(bootstrap, dlqTopic, 1);
        Schema schema = new Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Note\","
                + "\"namespace\":\"com.test\",\"fields\":[{\"name\":\"text\",\"type\":\"string\"}]}");
        Map<String, String> params = new LinkedHashMap<>();
        params.put("consumptionMode", "STREAMING");
        params.put("dlqEnabled", "true");
        params.put("dlqTopic", dlqTopic);
        params.put("dlqMaxRetries", "0");
        params.put("schemaRegistryEnabled", "true");
        params.put("schemaRegistryUrl", registryUrl);
        params.put("avroOutputFormat", "JSON");
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, params);
        Deliveries deliveries = new Deliveries();
        AdapterMember member = streamingMember(endpoint, group + "-m", deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> member.joinedOnce() && describe(admin, group).members().size() == 1);
            produceAvro(bootstrap, registryUrl, topic, schema, "first");
            produceBytes(bootstrap, topic, "poison", "not-avro-bytes-junk".getBytes(StandardCharsets.UTF_8));
            produceAvro(bootstrap, registryUrl, topic, schema, "third");
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 2 && lag(admin, group, topic, 1) == 0);
            List<ConsumerRecord<String, String>> dlq = readAll(bootstrap, dlqTopic, 1, 30_000L);
            report("streamingAvroPoisonPill", "deliveries " + deliveries.values() + "; dlq " + dlq.size());

            Assert.assertEquals(deliveries.values().toString(), 2, deliveries.total());
            Assert.assertTrue(deliveries.values().toString(), deliveries.values().get(0).contains("first"));
            Assert.assertTrue(deliveries.values().toString(), deliveries.values().get(1).contains("third"));
            Assert.assertEquals(1, dlq.size());
            Assert.assertEquals("poison", dlq.get(0).key());
            Assert.assertEquals("not-avro-bytes-junk", dlq.get(0).value());
            Assert.assertEquals("DESERIALIZATION", header(dlq.get(0), "CpiKafkaPlusDlqErrorType"));
            Assert.assertEquals("1", header(dlq.get(0), "CpiKafkaPlusDlqOriginalOffset"));
            Assert.assertEquals(Long.valueOf(3L), committed(admin, group).get(new TopicPartition(topic, 0)));
            assertStayedOnTheConsumerProtocol(admin, group, member);
        } finally {
            stopAll(member);
        }
    }

    /**
     * STREAMING without a DLQ, Error Handling Retry: a record that fails twice holds its partition
     * back (paused, rewound, resumed after the retry delay) and nothing after it is delivered or
     * committed until it succeeds.
     */
    @Test
    public void streamingRetryBacksOffThePartitionUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("retry");
        String group = group("retry");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        Map<String, String> params = new LinkedHashMap<>();
        params.put("consumptionMode", "STREAMING");
        params.put("errorHandling", "RETRY");
        params.put("retryDelaySeconds", "1");
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, params);
        Deliveries deliveries = new Deliveries();
        int[] flakyAttempts = {0};
        AdapterMember member = streamingMember(endpoint, group + "-m", deliveries.processor("m", () -> {
            if (deliveries.values().get(deliveries.total() - 1).startsWith("flaky") && ++flakyAttempts[0] <= 2) {
                throw new IllegalStateException("flaky attempt " + flakyAttempts[0]);
            }
        }));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> member.joinedOnce() && describe(admin, group).members().size() == 1);
            produce(bootstrap, topic, 0, "first", 1);
            produce(bootstrap, topic, 0, "flaky", 1);
            produce(bootstrap, topic, 0, "after", 2);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.values().contains("after-v1") && lag(admin, group, topic, 1) == 0);
            List<String> retries = log.linesWith(topic).stream()
                    .filter(line -> line.contains("consumer.partition.retry")).collect(Collectors.toList());
            report("streamingRetry", "deliveries " + deliveries.values() + "; retries " + retries);

            Assert.assertEquals("the flaky record is retried in place, nothing after it is delivered first",
                    List.of("first-v0", "flaky-v0", "flaky-v0", "flaky-v0", "after-v0", "after-v1"),
                    deliveries.values());
            Assert.assertEquals(String.join("\n", retries), 2, retries.size());
            for (String line : retries) {
                Assert.assertTrue(line, line.contains("partition=0 offset=1 "));
            }
            // The partition waited out the retry delay before each attempt.
            Assert.assertTrue(deliveries.toString(), deliveries.at(2) - deliveries.at(1) >= 900L);
            Assert.assertTrue(deliveries.toString(), deliveries.at(3) - deliveries.at(2) >= 900L);
            Assert.assertEquals(Long.valueOf(4L), committed(admin, group).get(new TopicPartition(topic, 0)));
            assertStayedOnTheConsumerProtocol(admin, group, member);
        } finally {
            stopAll(member);
        }
    }

    /** Commit Strategy Auto: the client commits on its own (auto commit), every record once. */
    @Test
    public void autoCommitDeliversAndCommitsUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("auto");
        String group = group("auto");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        produce(bootstrap, topic, 0, "p0", 5);
        produce(bootstrap, topic, 1, "p1", 5);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Map.of("commitStrategy", "AUTO"));
        Assert.assertEquals("true", member(endpoint).buildConsumerProperties()
                .get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG).toString());
        Deliveries deliveries = new Deliveries();
        AdapterMember member = consumerMember(endpoint, group + "-m", deliveries.processor("m"));
        try (Admin admin = admin(bootstrap)) {
            member.start();
            // Auto commit runs every 5 s; the lag reaches zero only through it.
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                    .until(() -> deliveries.total() >= 10 && lag(admin, group, topic, 2) == 0);
            report("autoCommit", "deliveries " + deliveries.perOffset() + "; committed " + committed(admin, group));

            Assert.assertEquals(deliveries.toString(), 10, deliveries.total());
            Assert.assertEquals(Collections.emptyMap(), deliveries.duplicates());
            Assert.assertEquals(Long.valueOf(5L), committed(admin, group).get(new TopicPartition(topic, 0)));
            Assert.assertEquals(Long.valueOf(5L), committed(admin, group).get(new TopicPartition(topic, 1)));
            assertStayedOnTheConsumerProtocol(admin, group, member);
        } finally {
            stopAll(member);
        }
    }

    /** The test ran where it should: the group is a consumer group, and nothing fell back to Classic. */
    private static void assertStayedOnTheConsumerProtocol(Admin admin, String group, AdapterMember member)
            throws Exception {
        Assert.assertEquals(GroupType.CONSUMER, describe(admin, group).type());
        Assert.assertEquals(GroupProtocol.CONSUMER, member.currentGroupProtocol());
        Assert.assertEquals(List.of("consumer"), selected(group, member.instanceId));
        Assert.assertEquals(Collections.emptyList(), lines(group, FALLBACK));
        Assert.assertEquals(Collections.emptyList(), lines(group, "consumer.groupProtocol.clientFailed"));
    }

    // ------------------------------------------------------------------------------------------
    // Stop and join
    // ------------------------------------------------------------------------------------------

    /**
     * stop() while the first poll is still joining returns quickly: the wakeup ends the poll at once,
     * well before its {@code batchTimeout} (30 s) and the 15 s doStop() waits for a running poll.
     */
    @Test
    public void stopDuringConsumerProtocolJoinReturns() throws Exception {
        String bootstrap = broker44();
        String topic = topic("stopjoin");
        String group = group("stopjoin");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Map.of("batchTimeout", "30000"));
        AdapterMember member = consumerMember(endpoint, group + "-m", exchange -> { });
        try {
            member.start();
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(1))
                    .until(() -> member.client() != null);
            boolean joinedAtStop = member.joinedOnce();
            long stopAt = System.currentTimeMillis();
            member.stop();
            long stopMs = System.currentTimeMillis() - stopAt;
            report("stopDuringJoin", "stop() took " + stopMs + " ms; joined at stop=" + joinedAtStop
                    + "; rebalances " + member.rebalances);

            // Only meaningful if stop() came before the join completed; a fast join skips the test.
            Assume.assumeFalse("the join completed before stop()", joinedAtStop);
            Assert.assertTrue("stop() took " + stopMs + " ms", stopMs < POLL_DRAIN_TIMEOUT_MS / 2);
            Assert.assertEquals(Collections.emptyList(), lines(group, "consumer.stop.pollStillRunning"));
            Assert.assertEquals(List.of("consumer"), selected(group, member.instanceId));
        } finally {
            stopAll(member);
        }
    }

    @Test
    public void idleMemberCountsAsJoinedUnderConsumerProtocol() throws Exception {
        String bootstrap = broker44();
        String topic = topic("idle");
        String group = group("idle");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
        CpiKafkaPlusEndpoint endpoint = endpoint(bootstrap, topic, group, Collections.<String, String>emptyMap());
        AdapterMember a = consumerMember(endpoint, group + "-a", exchange -> { });
        AdapterMember b = consumerMember(endpoint, group + "-b", exchange -> { });
        try (Admin admin = admin(bootstrap)) {
            a.start();
            b.start();
            ConsumerGroupDescription description = await().atMost(Duration.ofSeconds(60))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> describe(admin, group), d -> d.type() == GroupType.CONSUMER
                            && d.members().size() == 2 && partitionCounts(d).equals(List.of(0, 1)));
            AdapterMember idle = memberWithout(description, a, b);
            AdapterMember owner = idle == a ? b : a;
            boolean joined;
            try {
                await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(200))
                        .until(() -> idle.joinedOnce() && owner.joinedOnce());
                joined = true;
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                joined = false;
            }
            report("idleMember", "group " + summary(description) + "; idle " + idle.instanceId + " joinedOnce="
                    + idle.joinedOnce() + " rebalances " + idle.rebalances + "; owner joinedOnce=" + owner.joinedOnce()
                    + " rebalances " + owner.rebalances);

            Assert.assertTrue("the member with the partition joined", owner.joinedOnce());
            Assert.assertTrue("the idle member counts as joined: " + idle.rebalances, joined);
            Assert.assertTrue("its assignment callback ran with an empty set: " + idle.rebalances,
                    idle.assigned.stream().anyMatch(partitions -> partitions.isEmpty()));
        } finally {
            stopAll(b, a);
        }
    }

    /**
     * A consumer in a child JVM, polling until it is killed. Prints {@code ASSIGNED} once it owns a
     * partition. Its properties come as {@code key=value} arguments after the topic.
     */
    public static final class CrashingMember {

        private CrashingMember() {
        }

        static Process start(Properties props, String topic) throws Exception {
            List<String> command = new ArrayList<>();
            command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
            command.add("-cp");
            command.add(System.getProperty("java.class.path"));
            command.add(CrashingMember.class.getName());
            command.add(topic);
            for (String name : props.stringPropertyNames()) {
                command.add(name + "=" + props.getProperty(name));
            }
            for (Map.Entry<Object, Object> entry : props.entrySet()) {
                if (!(entry.getValue() instanceof String)) {
                    command.add(entry.getKey() + "=" + entry.getValue());
                }
            }
            return new ProcessBuilder(command).redirectErrorStream(true).start();
        }

        /**
         * Waits until the child prints {@code ASSIGNED}. Its output is read on a daemon thread, so a
         * child that hangs without printing cannot block the test past {@code timeout}; the caller
         * kills the child in any case. The thread keeps draining afterwards, so the child never
         * blocks on a full pipe until it is killed.
         */
        static void awaitAssigned(Process process, Duration timeout) throws Exception {
            CountDownLatch assigned = new CountDownLatch(1);
            List<String> seen = new CopyOnWriteArrayList<>();
            Thread reader = new Thread(() -> {
                try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(),
                        StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = out.readLine()) != null) {
                        if (line.equals("ASSIGNED")) {
                            assigned.countDown();
                        } else if (assigned.getCount() > 0 && seen.size() < 50) {
                            seen.add(line);
                        }
                    }
                } catch (Exception ignored) {
                    // stream closed by the kill
                }
            }, "crashing-member-output");
            reader.setDaemon(true);
            reader.start();
            if (!assigned.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("child consumer did not get a partition within " + timeout + ": " + seen);
            }
        }

        public static void main(String[] args) {
            Properties props = new Properties();
            for (int i = 1; i < args.length; i++) {
                int eq = args[i].indexOf('=');
                props.put(args[i].substring(0, eq), args[i].substring(eq + 1));
            }
            KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props, new ByteArrayDeserializer(),
                    new ByteArrayDeserializer());
            consumer.subscribe(List.of(args[0]));
            boolean announced = false;
            while (true) {
                consumer.poll(Duration.ofMillis(200));
                if (!announced && !consumer.assignment().isEmpty()) {
                    System.out.println("ASSIGNED");
                    System.out.flush();
                    announced = true;
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Brokers
    // ------------------------------------------------------------------------------------------

    private static String broker44() {
        return broker("4.4-bidirectional", KafkaTestInfrastructure.APACHE_KAFKA_4_4, null, false);
    }

    private static String broker40Disabled() {
        return broker("4.0-disabled", KafkaTestInfrastructure.APACHE_KAFKA_4_0, "disabled", false);
    }

    private static String broker44Disabled() {
        return broker("4.4-disabled", KafkaTestInfrastructure.APACHE_KAFKA_4_4, "disabled", false);
    }

    private static String broker44GroupVersionZero() {
        return broker("4.4-group.version=0", KafkaTestInfrastructure.APACHE_KAFKA_4_4, null, true);
    }

    /** Default migration policy, but at most one member per consumer group ({@code group.consumer.max.size}). */
    private static String broker44ConsumerMaxSizeOne() {
        return broker("4.4-consumer.max.size=1", KafkaTestInfrastructure.APACHE_KAFKA_4_4, null, false,
                Collections.singletonMap("KAFKA_GROUP_CONSUMER_MAX_SIZE", "1"));
    }

    /**
     * Starts (once) a broker with {@link KafkaTestInfrastructure#FAST_GROUP_TIMEOUTS} and checks the
     * configuration it really runs with.
     */
    private static synchronized String broker(String key, String image, String migrationPolicy,
            boolean groupVersionZero) {
        return broker(key, image, migrationPolicy, groupVersionZero, Collections.<String, String>emptyMap());
    }

    /**
     * As {@link #broker(String, String, String, boolean)}, with further broker variables
     * ({@code KAFKA_GROUP_CONSUMER_MAX_SIZE} is checked against the configuration the broker runs with).
     */
    private static synchronized String broker(String key, String image, String migrationPolicy,
            boolean groupVersionZero, Map<String, String> extraEnv) {
        KafkaContainer container = BROKERS.get(key);
        if (container == null) {
            Map<String, String> env = new HashMap<>(KafkaTestInfrastructure.FAST_GROUP_TIMEOUTS);
            if (migrationPolicy != null) {
                env.put("KAFKA_GROUP_CONSUMER_MIGRATION_POLICY", migrationPolicy);
            }
            env.putAll(extraEnv);
            container = KafkaTestInfrastructure.startKraftBroker(image, env);
            BROKERS.put(key, container);
            String bootstrap = container.getBootstrapServers();
            Map<String, String> effective = GroupProtocolCharacterizationIT.effectiveGroupConfig(bootstrap);
            Assert.assertEquals(migrationPolicy == null ? "bidirectional" : migrationPolicy,
                    effective.get("group.consumer.migration.policy"));
            Assert.assertEquals("10000", effective.get("group.consumer.session.timeout.ms"));
            if (extraEnv.containsKey("KAFKA_GROUP_CONSUMER_MAX_SIZE")) {
                Assert.assertEquals(extraEnv.get("KAFKA_GROUP_CONSUMER_MAX_SIZE"),
                        effective.get("group.consumer.max.size"));
            }
            if (groupVersionZero) {
                try {
                    GroupProtocolCharacterizationIT.downgradeGroupVersionToZero(bootstrap);
                } catch (Exception e) {
                    throw new IllegalStateException("group.version downgrade failed", e);
                }
                await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                        .until(() -> "absent".equals(GroupProtocolCharacterizationIT.groupVersion(bootstrap)));
            }
            report("broker", key + " " + image + " effective " + effective + " group.version="
                    + GroupProtocolCharacterizationIT.groupVersion(bootstrap));
        }
        return container.getBootstrapServers();
    }

    // ------------------------------------------------------------------------------------------
    // Members and endpoints
    // ------------------------------------------------------------------------------------------

    /** Single records, an emit every second, short polls; {@code extra} overrides these. */
    private static CpiKafkaPlusEndpoint endpoint(String bootstrap, String topic, String group,
            Map<String, String> extra) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("batchMode", "false");
        params.put("commitStrategy", "BATCH_COMPLETE");
        params.put("pollingIntervalSeconds", "1");
        params.put("batchTimeout", "1000");
        params.putAll(extra);
        return (CpiKafkaPlusEndpoint) ctx.getEndpoint(
                KafkaTestInfrastructure.buildEndpointUri(bootstrap, topic, group, params));
    }

    private static AdapterMember consumerMember(CpiKafkaPlusEndpoint endpoint, String instanceId,
            Processor processor) {
        return AdapterMember.scheduled(endpoint, instanceId, processor, GroupProtocol.CONSUMER,
                Collections.<String, Object>emptyMap());
    }

    /** A consumer-protocol member scheduled as STREAMING is: greedy, 1 s between idle polls. */
    private static AdapterMember streamingMember(CpiKafkaPlusEndpoint endpoint, String instanceId,
            Processor processor) {
        Assert.assertTrue(endpoint.isStreamingMode());
        AdapterMember member = consumerMember(endpoint, instanceId, processor);
        member.setGreedy(true);
        member.setDelay(1000L);
        return member;
    }

    /** A member that is never started, to read the properties it would build. */
    private static AdapterMember member(CpiKafkaPlusEndpoint endpoint) {
        return new AdapterMember(endpoint, "unused", exchange -> { }, GroupProtocol.CONSUMER,
                Collections.<String, Object>emptyMap());
    }

    /** A consumer-protocol member without a scheduler: the test calls {@code poll()} itself. */
    private static AdapterMember manualMember(CpiKafkaPlusEndpoint endpoint, String instanceId,
            Processor processor) {
        AdapterMember member = new AdapterMember(endpoint, instanceId, processor, GroupProtocol.CONSUMER,
                Collections.<String, Object>emptyMap());
        member.setStartScheduler(false);
        return member;
    }

    private static void stopAll(AdapterMember... members) {
        for (AdapterMember member : members) {
            try {
                member.stop();
            } catch (Exception e) {
                report("stop", member.instanceId + " failed to stop: " + e);
            }
        }
    }

    private static AdapterMember memberWithout(ConsumerGroupDescription description, AdapterMember... members) {
        for (MemberDescription m : description.members()) {
            if (m.assignment().topicPartitions().isEmpty()) {
                for (AdapterMember member : members) {
                    if (m.groupInstanceId().orElse("").equals(member.instanceId)) {
                        return member;
                    }
                }
            }
        }
        throw new AssertionError("no idle member in " + summary(description));
    }

    /** What the processor of each member saw. */
    private static final class Deliveries {
        private final List<Delivery> all = new CopyOnWriteArrayList<>();

        interface Hook {
            void run() throws Exception;
        }

        Processor processor(String member) {
            return processor(member, () -> { });
        }

        Processor processor(String member, Hook hook) {
            return exchange -> {
                all.add(new Delivery(member, exchange));
                hook.run();
            };
        }

        int total() {
            return all.size();
        }

        long count(String member) {
            return all.stream().filter(d -> d.member.equals(member)).count();
        }

        long firstAt() {
            return all.get(0).atMs;
        }

        long firstAt(String member) {
            return all.stream().filter(d -> d.member.equals(member)).findFirst().map(d -> d.atMs).orElse(-1L);
        }

        /** When the {@code index}-th delivery (0-based) happened. */
        long at(int index) {
            return all.get(index).atMs;
        }

        List<String> values() {
            return all.stream().map(d -> d.value).collect(Collectors.toList());
        }

        List<String> membersOf(int partition, long offset) {
            return all.stream().filter(d -> d.partition == partition && d.offset == offset).map(d -> d.member)
                    .collect(Collectors.toList());
        }

        Map<String, List<String>> perOffset() {
            Map<String, List<String>> result = new TreeMap<>();
            for (Delivery d : all) {
                result.computeIfAbsent(d.partition + "@" + d.offset, k -> new ArrayList<>()).add(d.member);
            }
            return result;
        }

        /** Offsets delivered more than once, with the members that got them. */
        Map<String, List<String>> duplicates() {
            Map<String, List<String>> result = new TreeMap<>(perOffset());
            result.values().removeIf(members -> members.size() < 2);
            return result;
        }

        Map<String, Long> perMember() {
            return all.stream().collect(Collectors.groupingBy(d -> d.member, TreeMap::new, Collectors.counting()));
        }

        @Override
        public String toString() {
            return perOffset().toString();
        }
    }

    private static final class Delivery {
        final String member;
        final int partition;
        final long offset;
        final String value;
        final long atMs = System.currentTimeMillis();

        Delivery(String member, Exchange exchange) {
            this.member = member;
            this.partition = exchange.getIn().getHeader("CpiKafkaPlusPartition", Integer.class);
            this.offset = exchange.getIn().getHeader("CpiKafkaPlusOffset", Long.class);
            this.value = exchange.getIn().getBody(String.class);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Broker-side state
    // ------------------------------------------------------------------------------------------

    private static Admin admin(String bootstrap) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000);
        return Admin.create(props);
    }

    /** The group exists again with a member, and the member still runs its first client. */
    private static boolean recreatedByTheSameClient(Admin admin, String group, AdapterMember member,
            KafkaConsumer<byte[], byte[]> first) {
        if (member.client() != first) {
            return false;
        }
        try {
            return !describe(admin, group).members().isEmpty();
        } catch (Exception e) {
            return false;
        }
    }

    private static ConsumerGroupDescription describe(Admin admin, String group) throws Exception {
        return admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get(10, TimeUnit.SECONDS);
    }

    private static Map<TopicPartition, Long> committed(Admin admin, String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        Map<TopicPartition, Long> result = new HashMap<>();
        offsets.forEach((tp, om) -> {
            if (om != null) {
                result.put(tp, om.offset());
            }
        });
        return result;
    }

    /** Sum over all partitions of log end offset minus committed offset (uncommitted counts fully). */
    private static long lag(Admin admin, String group, String topic, int partitions) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (int p = 0; p < partitions; p++) {
            request.put(new TopicPartition(topic, p), OffsetSpec.latest());
        }
        Map<TopicPartition, Long> committed = committed(admin, group);
        long lag = 0;
        for (Map.Entry<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> end
                : admin.listOffsets(request).all().get(10, TimeUnit.SECONDS).entrySet()) {
            lag += end.getValue().offset() - committed.getOrDefault(end.getKey(), 0L);
        }
        return lag;
    }

    private static Set<String> instanceIds(ConsumerGroupDescription description) {
        return description.members().stream().map(m -> m.groupInstanceId().orElse("-")).collect(Collectors.toSet());
    }

    private static Map<String, Set<TopicPartition>> partitionsOf(ConsumerGroupDescription description) {
        Map<String, Set<TopicPartition>> result = new TreeMap<>();
        for (MemberDescription m : description.members()) {
            result.put(m.groupInstanceId().orElse("-"), m.assignment().topicPartitions());
        }
        return result;
    }

    private static List<Integer> partitionCounts(ConsumerGroupDescription description) {
        return description.members().stream().map(m -> m.assignment().topicPartitions().size()).sorted()
                .collect(Collectors.toList());
    }

    private static String summary(ConsumerGroupDescription description) {
        StringBuilder sb = new StringBuilder();
        sb.append("type=").append(description.type()).append(" state=").append(description.groupState())
                .append(" members=[");
        for (MemberDescription member : description.members()) {
            sb.append(member.groupInstanceId().orElse("-"))
                    .append("{epoch=").append(member.memberEpoch().map(String::valueOf).orElse("?"))
                    .append(", partitions=").append(member.assignment().topicPartitions()).append("} ");
        }
        return sb.append("]").toString();
    }

    private static void produce(String bootstrap, String topic, int partition, String prefix, int count) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, partition, prefix + "-k" + i, prefix + "-v" + i)).get();
            }
        } catch (Exception e) {
            throw new IllegalStateException("produce failed", e);
        }
    }

    /** All records of {@code topic} on {@code bootstrap}, read from the beginning by a fresh group. */
    private static List<ConsumerRecord<String, String>> readAll(String bootstrap, String topic, int expected,
            long timeoutMs) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-cgp-reader-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<ConsumerRecord<String, String>> result = new ArrayList<>();
        try (KafkaConsumer<String, String> reader = new KafkaConsumer<>(props, new StringDeserializer(),
                new StringDeserializer())) {
            reader.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + timeoutMs;
            while (result.size() < expected && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : reader.poll(Duration.ofMillis(500))) {
                    result.add(record);
                }
            }
        }
        return result;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void produceAvro(String bootstrap, String registryUrl, String topic, Schema schema,
            String text) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", registryUrl);
        props.put("auto.register.schemas", true);
        GenericRecord record = new GenericData.Record(schema);
        record.put("text", text);
        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, 0, text, record)).get();
        } catch (Exception e) {
            throw new IllegalStateException("produce failed", e);
        }
    }

    private static void produceBytes(String bootstrap, String topic, String key, byte[] value) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, 0, key, value)).get();
        } catch (Exception e) {
            throw new IllegalStateException("produce failed", e);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Log lines
    // ------------------------------------------------------------------------------------------

    /** The adapter's diagnostic lines of {@code group} that contain {@code text}. */
    private static List<String> lines(String group, String text) {
        return log.linesWith(group).stream().filter(l -> l.contains(text)).collect(Collectors.toList());
    }

    private static List<String> since(String group, int mark) {
        List<String> all = lines(group, "");
        return all.subList(mark, all.size());
    }

    /** The {@code groupProtocol} of every consumer build of {@code instanceId}, in order. */
    private static List<String> selected(String group, String instanceId) {
        Pattern protocol = Pattern.compile("groupProtocol=(\\w+) groupInstanceId=" + Pattern.quote(instanceId) + "$");
        List<String> result = new ArrayList<>();
        for (String line : lines(group, SELECTED)) {
            Matcher matcher = protocol.matcher(line);
            if (matcher.find()) {
                result.add(matcher.group(1));
            }
        }
        return result;
    }

    private static void assertNoStaticConflict(List<String> lines) {
        for (String line : lines) {
            Assert.assertFalse(line, line.contains("UnreleasedInstanceIdException"));
            Assert.assertFalse(line, line.contains("FencedInstanceIdException"));
            Assert.assertFalse(line, COOLDOWN.matcher(line).find());
        }
    }

    private static void assertNonDecreasing(List<Long> samples) {
        for (int i = 1; i < samples.size(); i++) {
            Assert.assertTrue("committed offset moved back: " + compress(samples),
                    samples.get(i) >= samples.get(i - 1));
        }
    }

    /** {@code [-1, -1, 5, 5]} as {@code [-1x2, 5x2]}. */
    private static String compress(List<Long> samples) {
        List<String> runs = new ArrayList<>();
        for (int i = 0; i < samples.size();) {
            int j = i;
            while (j < samples.size() && samples.get(j).equals(samples.get(i))) {
                j++;
            }
            runs.add(samples.get(i) + "x" + (j - i));
            i = j;
        }
        return runs.toString();
    }

    private static String topic(String scenario) {
        return "it-cgp-" + scenario + "-" + System.nanoTime();
    }

    private static String group(String scenario) {
        return "grp-cgp-" + scenario + "-" + System.nanoTime();
    }

    private static void report(String test, String text) {
        System.out.println("CONSUMER-PROTOCOL-IT | " + test + " | " + text);
    }
}
