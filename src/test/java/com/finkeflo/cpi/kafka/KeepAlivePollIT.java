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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Integration test: verifies that keep-alive polls drive the group protocol
 * without consuming records or committing offsets.
 */
public class KeepAlivePollIT {

    private static DefaultCamelContext ctx;
    private static CpiKafkaPlusComponent component;

    @BeforeClass
    public static void setUp() throws Exception {
        KafkaTestInfrastructure.requireDockerAvailable();
        KafkaTestInfrastructure.startKafka();
        ctx = new DefaultCamelContext();
        component = new CpiKafkaPlusComponent();
        ctx.addComponent("cpi-kafka-plus", component);
        ctx.start();
    }

    @AfterClass
    public static void tearDown() throws Exception {
        if (ctx != null) {
            ctx.stop();
        }
    }

    @Test
    public void keepAlivePollDoesNotConsumeOrCommit() throws Exception {
        String topic = "it-keepalive-" + System.nanoTime();
        String group = "grp-keepalive-" + System.nanoTime();
        KafkaTestInfrastructure.createTopic(topic, 1);
        KafkaTestInfrastructure.produceStringMessages(topic,
                Arrays.asList("k1", "k2"),
                Arrays.asList("v1", "v2"));

        Map<String, String> params = new HashMap<>();
        params.put("batchMode", "false");
        params.put("commitStrategy", "BATCH_COMPLETE");
        // Langes Emit-Intervall: nach dem ersten Emit sind weitere poll()s Keep-Alive.
        params.put("pollingIntervalSeconds", "3600");

        Method pollMethod = CpiKafkaPlusConsumer.class.getDeclaredMethod("poll");
        pollMethod.setAccessible(true);

        List<Exchange> captured1 = new ArrayList<>();
        CpiKafkaPlusConsumer consumer1 = createConsumer(topic, group, params, captured1);
        try {
            consumer1.doStart();

            await().atMost(Duration.ofSeconds(15))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        // Each tick is made an emit: one fetch need not return both records, and
                        // an emit with an assignment restarts the 3600 s interval.
                        forceNextEmit(consumer1);
                        pollMethod.invoke(consumer1);
                        return captured1.size() >= 2;
                    });
            Assert.assertEquals("erster Emit muss beide Records konsumieren", 2, captured1.size());

            // Zwei weitere Records NACH dem Emit; die naechsten poll()s sind
            // Keep-Alive (Intervall nicht abgelaufen) und duerfen sie NICHT konsumieren.
            KafkaTestInfrastructure.produceStringMessages(topic,
                    Arrays.asList("k3", "k4"),
                    Arrays.asList("v3", "v4"));
            AtomicInteger keepAlivePolls = new AtomicInteger();
            await().pollDelay(Duration.ZERO)
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(200))
                    .until(() -> {
                        int polled = ((Integer) pollMethod.invoke(consumer1)).intValue();
                        return polled == 0 && keepAlivePolls.incrementAndGet() >= 6;
                    });
            Assert.assertEquals("Keep-Alive-Poll darf keine neuen Records konsumieren",
                    2, captured1.size());
        } finally {
            consumer1.doStop();
        }

        // Frischer Consumer in derselben Group muss k3/k4 noch sehen — Beweis,
        // dass die Keep-Alive-Polls weder committed noch die Position bewegt haben.
        List<Exchange> captured2 = new ArrayList<>();
        CpiKafkaPlusConsumer consumer2 = createConsumer(topic, group, params, captured2);
        try {
            consumer2.doStart();
            await().atMost(Duration.ofSeconds(15))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        forceNextEmit(consumer2);
                        pollMethod.invoke(consumer2);
                        return captured2.size() >= 2;
                    });
            Assert.assertEquals("neuer Consumer muss genau die 2 un-konsumierten Records sehen",
                    2, captured2.size());
        } finally {
            consumer2.doStop();
        }
    }

    @Test
    public void firstTickAfterTenSecondsOnlyKeepsAlive() throws Exception {
        String topic = "it-timing-" + System.nanoTime();
        KafkaTestInfrastructure.createTopic(topic, 1);
        KafkaTestInfrastructure.produceStringMessages(topic, List.of("a", "b"), List.of("first", "second"));
        CpiKafkaPlusEndpoint endpoint = scheduledEndpoint(topic, 11);
        List<Long> times = new CopyOnWriteArrayList<>();
        List<String> values = new CopyOnWriteArrayList<>();
        CpiKafkaPlusConsumer consumer = (CpiKafkaPlusConsumer) endpoint.createConsumer(exchange -> {
            times.add(System.nanoTime());
            values.add(exchange.getIn().getBody(String.class));
        });
        try {
            consumer.start();
            await().atMost(Duration.ofSeconds(50)).until(() -> values.size() >= 2);
            Assert.assertEquals(List.of("first", "second"), values);
            long gapMs = TimeUnit.NANOSECONDS.toMillis(times.get(1) - times.get(0));
            Assert.assertTrue("expected two fixed-delay ticks, got " + gapMs + "ms",
                    gapMs >= 20_000 && gapMs < 30_000);
        } finally {
            consumer.stop();
        }
    }

    @Test
    public void staggeredStaticMembersKeepTheirIdsAndReduceLag() throws Exception {
        String topic = "it-staggered-" + System.nanoTime();
        KafkaTestInfrastructure.createTopic(topic, 1);
        List<String> backlog = List.of("a", "b", "c", "d");
        KafkaTestInfrastructure.produceStringMessages(topic, backlog, backlog);
        CpiKafkaPlusEndpoint endpoint = scheduledEndpoint(topic, 60);
        String group = endpoint.getGroupId();
        TopicPartition partition = new TopicPartition(topic, 0);
        CpiKafkaPlusConsumer first = member(endpoint, "first");
        CpiKafkaPlusConsumer second = member(endpoint, "second");
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                KafkaTestInfrastructure.getBootstrapServers()))) {
            first.start();
            await().atMost(Duration.ofSeconds(25)).until(() -> committed(admin, group, partition) == 1);
            // With the old 60 s delay, the second poll returns before the first member
            // rejoins at 60 s, then waits past the 30 s session timeout to sync.
            second.setInitialDelay(36_000);
            second.start();
            Set<String> ids = await().atMost(Duration.ofSeconds(65))
                    .pollInterval(Duration.ofSeconds(1))
                    .until(() -> stableMembers(admin, group), members -> members.size() == 2);
            // Watch for longer than a session timeout, across the next emit.
            await().during(Duration.ofSeconds(32)).atMost(Duration.ofSeconds(40))
                    .pollInterval(Duration.ofSeconds(1))
                    .until(() -> ids.equals(stableMembers(admin, group)));
            long offset = committed(admin, group, partition);
            // A slow run can reach a further emit, so do not pin the exact offset.
            Assert.assertTrue("lag must fall below 3, committed offset " + offset, offset >= 2);
        } finally {
            second.stop();
            first.stop();
        }
    }

    private CpiKafkaPlusEndpoint scheduledEndpoint(String topic, int interval) {
        return (CpiKafkaPlusEndpoint) ctx.getEndpoint(KafkaTestInfrastructure.buildEndpointUri(
                topic, "grp-" + topic, Map.of("pollingIntervalSeconds", Integer.toString(interval),
                        "batchMode", "false", "maxPollRecords", "1", "commitStrategy", "BATCH_COMPLETE")));
    }

    private CpiKafkaPlusConsumer member(CpiKafkaPlusEndpoint endpoint, String instance) {
        // Held on Classic: these tests cover the pending Classic join of #325, while the default is
        // the consumer protocol. ConsumerGroupProtocolIT covers the keep-alive under the consumer protocol.
        return AdapterMember.scheduled(endpoint, instance, exchange -> {}, GroupProtocol.CLASSIC,
                Collections.<String, Object>emptyMap());
    }

    private static long committed(Admin admin, String group, TopicPartition partition) throws Exception {
        OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
        return offset == null ? -1 : offset.offset();
    }

    private static Set<String> stableMembers(Admin admin, String group) throws Exception {
        ConsumerGroupDescription description = admin.describeConsumerGroups(List.of(group))
                .describedGroups().get(group).get(5, TimeUnit.SECONDS);
        if (description.groupState() != GroupState.STABLE) {
            return Set.of();
        }
        return description.members().stream().map(MemberDescription::consumerId).collect(Collectors.toSet());
    }

    private CpiKafkaPlusConsumer createConsumer(String topic, String groupId,
                                                Map<String, String> params,
                                                List<Exchange> captured) throws Exception {
        String uri = KafkaTestInfrastructure.buildEndpointUri(topic, groupId, params);
        CpiKafkaPlusEndpoint endpoint = (CpiKafkaPlusEndpoint) ctx.getEndpoint(uri);
        Processor capturingProcessor = new Processor() {
            @Override
            public void process(Exchange exchange) throws Exception {
                captured.add(exchange);
            }
        };
        return new CpiKafkaPlusConsumer(endpoint, capturingProcessor);
    }

    /** Makes the next tick an emit cycle, as if the polling interval had passed. */
    private static void forceNextEmit(CpiKafkaPlusConsumer consumer) throws Exception {
        Field lastEmit = CpiKafkaPlusConsumer.class.getDeclaredField("lastEmitTimeMs");
        lastEmit.setAccessible(true);
        lastEmit.setLong(consumer, 0L);
    }
}
