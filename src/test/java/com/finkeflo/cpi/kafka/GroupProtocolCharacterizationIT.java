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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.admin.UpdateFeaturesOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InconsistentGroupProtocolException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Characterization of the consumer group protocols (KIP-848 {@code group.protocol=consumer} and
 * Classic) against real brokers: Kafka 3.9 (the shared Confluent 7.9.5 container), Kafka 4.0 and
 * Kafka 4.4. Every test drives raw {@link KafkaConsumer}s (no adapter code) and pins the exception
 * class, cause chain and message, or the group state, that the broker actually produces.
 *
 * <p>The results are evidence for the failure classifier of the consumer protocol rollout
 * (issue #326); the assertions describe observed behaviour, not desired behaviour. Each observation
 * is also printed as one line starting with {@code CHARACTERIZATION |} so a run can be read from
 * the Failsafe output.
 *
 * <p>Classic members are configured like the adapter's sender (CooperativeStickyAssignor, static
 * {@code group.instance.id}, session timeout 30 s, heartbeat 10 s, plain {@code close(Duration)}
 * which sends no LeaveGroup for a static member). Consumer-protocol members only set
 * {@code group.protocol=consumer}; their timeouts come from {@link KafkaTestInfrastructure#FAST_GROUP_TIMEOUTS}.
 */
public class GroupProtocolCharacterizationIT {

    private static final String CLASSIC = "classic";
    private static final String CONSUMER = "consumer";
    private static final String KAFKA_3_9 = "confluentinc/cp-kafka:7.9.5 (Kafka 3.9)";

    /** Session timeout of the adapter's classic sender (CpiKafkaPlusConsumer.SESSION_TIMEOUT_MS). */
    private static final int CLASSIC_SESSION_TIMEOUT_MS = 30_000;
    /** How long a single member is polled for a failure (the brief's 30 s). */
    private static final Duration POLL_BUDGET = Duration.ofSeconds(30);

    /** Text of kafka-clients' AbstractHeartbeatRequestManager.CONSUMER_PROTOCOL_NOT_SUPPORTED_MSG. */
    private static final String CONSUMER_PROTOCOL_NOT_SUPPORTED = "The cluster does not support the new CONSUMER "
            + "group protocol. Set group.protocol=classic on the consumer configs to revert to the CLASSIC protocol "
            + "until the cluster is upgraded.";

    private static final Map<String, KafkaContainer> BROKERS = new LinkedHashMap<>();

    @BeforeClass
    public static void setUp() {
        KafkaTestInfrastructure.requireDockerAvailable();
    }

    @AfterClass
    public static synchronized void tearDown() {
        for (KafkaContainer container : BROKERS.values()) {
            container.stop();
        }
        BROKERS.clear();
    }

    // ------------------------------------------------------------------------------------------
    // Brokers without the consumer protocol
    // ------------------------------------------------------------------------------------------

    @Test
    public void consumerProtocolAgainstKafka39Broker() throws Exception {
        KafkaTestInfrastructure.startKafka();
        String bootstrap = KafkaTestInfrastructure.getBootstrapServers();
        String topic = topic("k39");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);

        try (Member member = Member.start("k39", consumerProps(bootstrap, group("k39"), CONSUMER, null), topic)) {
            member.awaitErrorOrAssignment(POLL_BUDGET);
            report("consumerProtocolAgainstKafka39Broker", KAFKA_3_9, "consumer member", member);

            Throwable error = member.error;
            // OBSERVED: broker path (the 3.9 broker advertises ConsumerGroupHeartbeat and answers
            // UNSUPPORTED_VERSION), so there is no cause; the client-side path would wrap one.
            assertFailure(error, UnsupportedVersionException.class, CONSUMER_PROTOCOL_NOT_SUPPORTED);
        }
    }

    @Test
    public void consumerProtocolWithGroupVersionZero() throws Exception {
        KafkaContainer broker = KafkaTestInfrastructure.startKraftBroker(
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, KafkaTestInfrastructure.FAST_GROUP_TIMEOUTS);
        try {
            String bootstrap = broker.getBootstrapServers();
            String before = groupVersion(bootstrap);
            String downgrade = downgradeGroupVersionToZero(bootstrap);
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                    .until(() -> !groupVersion(bootstrap).startsWith("1"));
            String after = groupVersion(bootstrap);
            log("consumerProtocolWithGroupVersionZero", KafkaTestInfrastructure.APACHE_KAFKA_4_4,
                    "group.version before=" + before + " downgrade=" + downgrade + " after=" + after);

            String topic = topic("gv0");
            KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);
            try (Member member = Member.start("gv0", consumerProps(bootstrap, group("gv0"), CONSUMER, null), topic)) {
                member.awaitErrorOrAssignment(POLL_BUDGET);
                report("consumerProtocolWithGroupVersionZero", KafkaTestInfrastructure.APACHE_KAFKA_4_4,
                        "consumer member, group.version=0", member);

                Throwable error = member.error;
                // OBSERVED: SAFE_DOWNGRADE is accepted, group.version disappears from the finalized
                // features, and the failure is the same broker-path exception as on 3.9.
                Assert.assertEquals("SAFE_DOWNGRADE accepted", downgrade);
                Assert.assertEquals("absent", after);
                assertFailure(error, UnsupportedVersionException.class, CONSUMER_PROTOCOL_NOT_SUPPORTED);
            }
        } finally {
            broker.stop();
        }
    }

    // ------------------------------------------------------------------------------------------
    // Online upgrade Classic -> Consumer
    // ------------------------------------------------------------------------------------------

    @Test
    public void upgradeOfNonEmptyCooperativeStickyGroupAllowed_4_4() throws Exception {
        upgradeOfNonEmptyCooperativeStickyGroup("upgradeOfNonEmptyCooperativeStickyGroupAllowed_4_4",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default());
    }

    /** Same scenario on 4.0, so gate condition 1 is answered for both broker lines. */
    @Test
    public void upgradeOfNonEmptyCooperativeStickyGroupAllowed_4_0() throws Exception {
        upgradeOfNonEmptyCooperativeStickyGroup("upgradeOfNonEmptyCooperativeStickyGroupAllowed_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Default());
    }

    private void upgradeOfNonEmptyCooperativeStickyGroup(String test, String image, String bootstrap)
            throws Exception {
        String topic = topic("upg");
        String group = group("upg");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);
        produce(bootstrap, topic, "before", 10);

        try (Member classic = Member.start("classic", consumerProps(bootstrap, group, CLASSIC, "upg-a"), topic)) {
            classic.awaitRecords(10, POLL_BUDGET);
            Assert.assertEquals("classic group before the upgrade", GroupType.CLASSIC, describe(bootstrap, group).type());

            try (Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "upg-b"), topic)) {
                await().atMost(POLL_BUDGET).pollInterval(Duration.ofMillis(200)).until(() ->
                        consumer.error != null || classic.error != null
                                || (!consumer.assignment.isEmpty() && !classic.assignment.isEmpty()));
                int classicBefore = classic.records.get();
                produce(bootstrap, topic, "after", 40);
                await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(200)).until(() ->
                        consumer.error != null || classic.error != null
                                || classic.records.get() + consumer.records.get() >= classicBefore + 40);

                ConsumerGroupDescription description = describe(bootstrap, group);
                report(test, image, "classic member (CooperativeSticky, static)", classic);
                report(test, image, "consumer member (static)", consumer);
                log(test, image, "group after upgrade: " + summary(description));

                Assert.assertNull(chain(consumer.error), consumer.error);
                Assert.assertNull(chain(classic.error), classic.error);
                Assert.assertEquals(GroupType.CONSUMER, description.type());
                Assert.assertFalse("consumer member owns a partition", consumer.assignment.isEmpty());
                Assert.assertFalse("classic member still owns a partition", classic.assignment.isEmpty());
                Assert.assertTrue("consumer member consumed", consumer.records.get() > 0);
                Assert.assertTrue("classic member consumed after the upgrade", classic.records.get() > classicBefore);
            }
        }
    }

    @Test
    public void upgradeOfNonEmptyClassicGroupDenied_4_0() throws Exception {
        upgradeOfNonEmptyClassicGroupDenied("upgradeOfNonEmptyClassicGroupDenied_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Disabled());
    }

    @Test
    public void upgradeOfNonEmptyClassicGroupDenied_4_4() throws Exception {
        upgradeOfNonEmptyClassicGroupDenied("upgradeOfNonEmptyClassicGroupDenied_4_4",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Disabled());
    }

    private void upgradeOfNonEmptyClassicGroupDenied(String test, String image, String bootstrap) throws Exception {
        String topic = topic("deny");
        String group = group("deny");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        try (Member classic = Member.start("classic", consumerProps(bootstrap, group, CLASSIC, "deny-a"), topic)) {
            classic.awaitAssignment(POLL_BUDGET);
            try (Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "deny-b"), topic)) {
                consumer.awaitErrorOrAssignment(POLL_BUDGET);
                report(test, image, "consumer member joining non-empty classic group, policy=disabled", consumer);
                report(test, image, "classic member", classic);
                log(test, image, "group: " + summary(describe(bootstrap, group)));

                Throwable error = consumer.error;
                assertFailure(error, GroupIdNotFoundException.class, "Cannot upgrade classic group " + group
                        + " to consumer group because online upgrade is disabled.");
                Assert.assertNull("classic member unaffected", classic.error);
                Assert.assertEquals(GroupType.CLASSIC, describe(bootstrap, group).type());
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Static membership
    // ------------------------------------------------------------------------------------------

    @Test
    public void sameStaticIdTwiceUnderConsumerProtocol() throws Exception {
        String test = "sameStaticIdTwiceUnderConsumerProtocol";
        String image = KafkaTestInfrastructure.APACHE_KAFKA_4_4;
        String bootstrap = broker44Default();
        String topic = topic("twice");
        String group = group("twice");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        try (Member first = Member.start("first", consumerProps(bootstrap, group, CONSUMER, "twice-x"), topic)) {
            first.awaitAssignment(POLL_BUDGET);
            try (Member second = Member.start("second", consumerProps(bootstrap, group, CONSUMER, "twice-x"), topic)) {
                second.awaitErrorOrAssignment(POLL_BUDGET);
                report(test, image, "second member, same group.instance.id", second);
                report(test, image, "first member", first);

                assertFailure(second.error, UnreleasedInstanceIdException.class, null);
                Assert.assertTrue(second.error.getMessage(), second.error.getMessage().matches(
                        "Static member \\S+ with instance id twice-x cannot join the group because the instance id "
                        + "is owned by \\S+ member\\."));
                Assert.assertNull(chain(first.error), first.error);
            }
        }
    }

    @Test
    public void sameStaticIdClassicStoppedThenConsumer() throws Exception {
        sameStaticIdClassicStoppedThenConsumer("sameStaticIdClassicStoppedThenConsumer",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default());
    }

    @Test
    public void sameStaticIdClassicStoppedThenConsumer_4_0() throws Exception {
        sameStaticIdClassicStoppedThenConsumer("sameStaticIdClassicStoppedThenConsumer_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Default());
    }

    private void sameStaticIdClassicStoppedThenConsumer(String test, String image, String bootstrap) throws Exception {
        String topic = topic("cstop");
        String group = group("cstop");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        Member classic = Member.start("classic", consumerProps(bootstrap, group, CLASSIC, "cstop-s"), topic);
        try {
            classic.awaitAssignment(POLL_BUDGET);
        } finally {
            classic.close(); // static classic member: close(Duration) sends no LeaveGroup
        }
        ConsumerGroupDescription stopped = describe(bootstrap, group);
        log(test, image, "classic member closed without LeaveGroup; group: " + summary(stopped));
        // Precondition of the scenario: the stopped classic incarnation is still registered.
        Assert.assertEquals(GroupType.CLASSIC, stopped.type());
        Assert.assertEquals(1, stopped.members().size());
        Assert.assertEquals("cstop-s", stopped.members().iterator().next().groupInstanceId().orElse(null));

        Attempts attempts = joinWithRetries(() -> Member.start("consumer",
                consumerProps(bootstrap, group, CONSUMER, "cstop-s"), topic), CLASSIC_SESSION_TIMEOUT_MS + 25_000L,
                CLASSIC_SESSION_TIMEOUT_MS + 5_000L);
        ConsumerGroupDescription held = describe(bootstrap, group);
        log(test, image, "group while the consumer incarnation still runs: " + summary(held));
        attempts.report(test, image, "consumer member, same group.instance.id after classic stop");

        // OBSERVED: no cooldown and no refusal. The first consumer incarnation takes over the static
        // registration of the stopped classic member at once (the group is converted to CONSUMER).
        Assert.assertNull("first attempt must not fail: " + attempts, attempts.firstError);
        Assert.assertEquals("joined on the first attempt: " + attempts, 1, attempts.lines.size());
        Assert.assertTrue("joined without waiting for the classic session: " + attempts,
                attempts.succeededAtMs < 5_000L);
        // ... and keeps the partitions after the stopped classic member's session (30 s) has expired
        Assert.assertNull("no late failure: " + chain(attempts.heldError), attempts.heldError);
        Assert.assertEquals(2, attempts.heldAssignment.size());
        Assert.assertEquals(GroupType.CONSUMER, held.type());
        Assert.assertEquals(1, held.members().size());
    }

    @Test
    public void sameStaticIdClassicRunningThenConsumer() throws Exception {
        sameStaticIdClassicRunningThenConsumer("sameStaticIdClassicRunningThenConsumer",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default(), false);
    }

    /** Same with auto-commit on the classic member (adapter commitStrategy=AUTO). */
    @Test
    public void sameStaticIdClassicRunningThenConsumer_autoCommit() throws Exception {
        sameStaticIdClassicRunningThenConsumer("sameStaticIdClassicRunningThenConsumer_autoCommit",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default(), true);
    }

    @Test
    public void sameStaticIdClassicRunningThenConsumer_4_0() throws Exception {
        sameStaticIdClassicRunningThenConsumer("sameStaticIdClassicRunningThenConsumer_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Default(), false);
    }

    private void sameStaticIdClassicRunningThenConsumer(String test, String image, String bootstrap,
            boolean classicAutoCommit) throws Exception {
        String topic = topic("crun");
        String group = group("crun");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        Properties classicProps = consumerProps(bootstrap, group, CLASSIC, "crun-s");
        classicProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(classicAutoCommit));
        try (Member classic = Member.start("classic", classicProps, topic)) {
            classic.awaitAssignment(POLL_BUDGET);
            try (Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "crun-s"), topic)) {
                // Both incarnations keep polling; record every change of group type, membership and
                // client-side state, so a ping-pong between the two shows up as such.
                List<String> timeline = observe(bootstrap, group, POLL_BUDGET,
                        () -> consumer.error != null || classic.error != null, classic, consumer);
                // keep the survivor polling a little longer: it must not fail late
                Thread.sleep(5_000L);
                log(test, image, "timeline " + timeline);
                report(test, image, "consumer member, same id while classic runs", consumer);
                report(test, image, "classic member (still running)", classic);
                ConsumerGroupDescription end = describe(bootstrap, group);
                log(test, image, "group: " + summary(end));

                // OBSERVED: the consumer member takes over the static id at once (group converted to
                // CONSUMER) while the running classic member still believes it owns its partitions
                // (both report the same partitions). Who wins depends on how the classic member
                // first learns about it:
                Assert.assertTrue("group was converted to CONSUMER first: " + timeline,
                        timeline.stream().anyMatch(line -> line.contains(" Consumer/")));
                Assert.assertTrue("both incarnations owned both partitions at the same time: " + timeline,
                        timeline.stream().anyMatch(line -> line.contains(
                                "| classic assigned=2 error=- | consumer assigned=2 error=-")));
                if (classicAutoCommit) {
                    // its auto-commit (5 s) gets UNKNOWN_MEMBER_ID, it rejoins with the same static
                    // id, replaces the consumer member, the group goes back to CLASSIC, and the
                    // consumer member's next heartbeat fails fatally (~6 s).
                    assertFailure(consumer.error, GroupIdNotFoundException.class,
                            "Group " + group + " is not a consumer group.");
                    Assert.assertNull(chain(classic.error), classic.error);
                    Assert.assertEquals(GroupType.CLASSIC, end.type());
                } else {
                    // adapter default (no auto-commit): its next heartbeat (10 s) is answered with
                    // FENCED_INSTANCE_ID, fatal for the classic member; the consumer member stays.
                    assertFailure(classic.error, FencedInstanceIdException.class,
                            "The broker rejected this static consumer since another consumer with the same "
                            + "group.instance.id has registered with a different member.id.");
                    Assert.assertNull(chain(consumer.error), consumer.error);
                    Assert.assertEquals(2, consumer.assignment.size());
                    Assert.assertEquals(GroupType.CONSUMER, end.type());
                }
            }
        }
    }

    @Test
    public void sameStaticIdConsumerStoppedThenClassic() throws Exception {
        String test = "sameStaticIdConsumerStoppedThenClassic";
        String image = KafkaTestInfrastructure.APACHE_KAFKA_4_4;
        String bootstrap = broker44Default();
        String topic = topic("kstop");
        String group = group("kstop");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "kstop-s"), topic);
        try {
            consumer.awaitAssignment(POLL_BUDGET);
        } finally {
            consumer.close(); // static consumer member: close(Duration) sends a temporary leave (epoch -2)
        }
        ConsumerGroupDescription stopped = describe(bootstrap, group);
        log(test, image, "consumer member closed; group: " + summary(stopped));
        // Precondition of the scenario: the stopped consumer incarnation is still registered (epoch -2).
        Assert.assertEquals(GroupType.CONSUMER, stopped.type());
        Assert.assertEquals(1, stopped.members().size());
        MemberDescription placeholder = stopped.members().iterator().next();
        Assert.assertEquals("kstop-s", placeholder.groupInstanceId().orElse(null));
        Assert.assertEquals(Integer.valueOf(-2), placeholder.memberEpoch().orElse(null));

        Attempts attempts = joinWithRetries(() -> Member.start("classic",
                consumerProps(bootstrap, group, CLASSIC, "kstop-s"), topic), CLASSIC_SESSION_TIMEOUT_MS + 25_000L,
                15_000L);
        ConsumerGroupDescription held = describe(bootstrap, group);
        log(test, image, "group while the classic incarnation still runs: " + summary(held));
        attempts.report(test, image, "classic member, same group.instance.id after consumer stop");

        // OBSERVED: no cooldown and no refusal; the classic incarnation replaces the temporarily
        // left (epoch -2) consumer member at once and the group is converted back to CLASSIC.
        Assert.assertNull("first attempt must not fail: " + attempts, attempts.firstError);
        Assert.assertEquals("joined on the first attempt: " + attempts, 1, attempts.lines.size());
        Assert.assertTrue("joined without waiting for the consumer session: " + attempts,
                attempts.succeededAtMs < 5_000L);
        // ... and keeps the partitions after the consumer-group session (10 s) has expired
        Assert.assertNull("no late failure: " + chain(attempts.heldError), attempts.heldError);
        Assert.assertEquals(2, attempts.heldAssignment.size());
        Assert.assertEquals(GroupType.CLASSIC, held.type());
        Assert.assertEquals(1, held.members().size());
    }

    // ------------------------------------------------------------------------------------------
    // Rollback / fallback: classic members and consumer-type groups
    // ------------------------------------------------------------------------------------------

    @Test
    public void classicMemberRejoinsConvertedGroupAfterLastConsumerMemberLeaves() throws Exception {
        classicMemberRejoinsConvertedGroup("classicMemberRejoinsConvertedGroupAfterLastConsumerMemberLeaves",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default());
    }

    @Test
    public void classicMemberRejoinsConvertedGroupAfterLastConsumerMemberLeaves_4_0() throws Exception {
        classicMemberRejoinsConvertedGroup("classicMemberRejoinsConvertedGroupAfterLastConsumerMemberLeaves_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Default());
    }

    private void classicMemberRejoinsConvertedGroup(String test, String image, String bootstrap) throws Exception {
        String topic = topic("rollback");
        String group = group("rollback");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        try (Member classic = Member.start("classic", consumerProps(bootstrap, group, CLASSIC, "rb-a"), topic)) {
            classic.awaitAssignment(POLL_BUDGET);
            Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "rb-b"), topic);
            ConsumerGroupDescription converted;
            try {
                await().atMost(POLL_BUDGET).pollInterval(Duration.ofMillis(200))
                        .until(() -> consumer.error != null || !consumer.assignment.isEmpty());
                converted = describe(bootstrap, group);
                log(test, image, "while both run: " + summary(converted));
                report(test, image, "consumer member (before leaving)", consumer);
            } finally {
                consumer.close();
            }
            long leftAt = System.currentTimeMillis();

            await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(500)).until(() ->
                    classic.error != null || (describe(bootstrap, group).type() == GroupType.CLASSIC
                            && classic.assignment.size() == 2));
            long backAfter = System.currentTimeMillis() - leftAt;
            ConsumerGroupDescription after = describe(bootstrap, group);
            report(test, image, "classic member after last consumer member left", classic);
            log(test, image, "group CLASSIC with all partitions on the classic member " + backAfter
                    + " ms after the consumer member closed: " + summary(after));

            Assert.assertEquals(GroupType.CONSUMER, converted.type());
            Assert.assertNull(chain(classic.error), classic.error);
            Assert.assertEquals(GroupType.CLASSIC, after.type());
            Assert.assertEquals(2, classic.assignment.size());
        }
    }

    @Test
    public void classicMemberJoinsConsumerTypeGroup_disabled() throws Exception {
        // OBSERVED: refused on 4.4 (policy disabled), see KAFKA-20640 (fixed in 4.2.2)
        classicMemberJoinsConsumerTypeGroup("classicMemberJoinsConsumerTypeGroup_disabled",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Disabled(), true);
    }

    @Test
    public void classicMemberJoinsConsumerTypeGroup_disabled_4_0() throws Exception {
        // OBSERVED: 4.0 accepts the classic member despite policy disabled (KAFKA-20640)
        classicMemberJoinsConsumerTypeGroup("classicMemberJoinsConsumerTypeGroup_disabled_4_0",
                KafkaTestInfrastructure.APACHE_KAFKA_4_0, broker40Disabled(), false);
    }

    @Test
    public void classicMemberJoinsConsumerTypeGroup_upgrade() throws Exception {
        classicMemberJoinsConsumerTypeGroup("classicMemberJoinsConsumerTypeGroup_upgrade",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Upgrade(), false);
    }

    @Test
    public void classicMemberJoinsConsumerTypeGroup_bidirectional() throws Exception {
        classicMemberJoinsConsumerTypeGroup("classicMemberJoinsConsumerTypeGroup_bidirectional",
                KafkaTestInfrastructure.APACHE_KAFKA_4_4, broker44Default(), false);
    }

    private void classicMemberJoinsConsumerTypeGroup(String test, String image, String bootstrap,
            boolean refused) throws Exception {
        String topic = topic("fallback");
        String group = group("fallback");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 2);

        try (Member consumer = Member.start("consumer", consumerProps(bootstrap, group, CONSUMER, "fb-a"), topic)) {
            consumer.awaitAssignment(POLL_BUDGET);
            Assert.assertEquals(GroupType.CONSUMER, describe(bootstrap, group).type());
            try (Member classic = Member.start("classic", consumerProps(bootstrap, group, CLASSIC, "fb-b"), topic)) {
                classic.awaitErrorOrAssignment(POLL_BUDGET);
                report(test, image, "classic member joining a consumer-type group", classic);
                report(test, image, "consumer member", consumer);
                ConsumerGroupDescription description = describe(bootstrap, group);
                log(test, image, "group: " + summary(description));

                Assert.assertNull(chain(consumer.error), consumer.error);
                Assert.assertEquals(GroupType.CONSUMER, description.type());
                if (refused) {
                    assertFailure(classic.error, InconsistentGroupProtocolException.class,
                            "The group member's supported protocols are incompatible with those of existing "
                            + "members or first group member tried to join with empty protocol type or empty "
                            + "protocol list.");
                    Assert.assertEquals(1, description.members().size());
                } else {
                    // joins as a classic member of the consumer-type group (one rebalance, ~10 s)
                    Assert.assertNull(chain(classic.error), classic.error);
                    Assert.assertEquals(1, classic.assignment.size());
                    Assert.assertEquals(2, description.members().size());
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Negative case and idle members
    // ------------------------------------------------------------------------------------------

    @Test
    public void groupIdNotFoundFromOtherCause() throws Exception {
        String test = "groupIdNotFoundFromOtherCause";
        String image = KafkaTestInfrastructure.APACHE_KAFKA_4_4;
        String bootstrap = broker44Default();
        String group = group("gone");
        // Subscribed to a topic that does not exist: the member joins (epoch > 0) but never gets a
        // partition, so any GROUP_ID_NOT_FOUND it sees arrives before its first assignment.
        String missingTopic = topic("missing");
        Properties props = consumerProps(bootstrap, group, CONSUMER, "gone-s");
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");

        try (Member member = Member.start("member", props, missingTopic)) {
            await().atMost(POLL_BUDGET).pollInterval(Duration.ofMillis(200)).until(() ->
                    member.error != null || describe(bootstrap, group).members().size() == 1);
            List<String> steps = new ArrayList<>();
            try (Admin admin = admin(bootstrap)) {
                for (int attempt = 1; attempt <= 5 && member.error == null; attempt++) {
                    try {
                        admin.removeMembersFromConsumerGroup(group, new RemoveMembersFromConsumerGroupOptions(
                                Collections.singletonList(new MemberToRemove("gone-s")))).all().get();
                        steps.add("attempt " + attempt + ": removeMembers ok");
                        admin.deleteConsumerGroups(Collections.singletonList(group)).all().get();
                        steps.add("attempt " + attempt + ": deleteConsumerGroups ok");
                        break;
                    } catch (Exception e) {
                        steps.add("attempt " + attempt + ": " + chain(e));
                        Thread.sleep(500L);
                    }
                }
            }
            log(test, image, "admin steps: " + steps);
            member.awaitError(Duration.ofSeconds(15));
            report(test, image, "consumer member after its group was deleted, before first assignment", member);

            // OBSERVED: same class as the refused upgrade, told apart only by the message.
            Assert.assertTrue("removeMembers + deleteConsumerGroups succeeded: " + steps,
                    steps.stream().anyMatch(step -> step.endsWith("deleteConsumerGroups ok")));
            assertFailure(member.error, GroupIdNotFoundException.class, "Consumer group " + group + " not found.");
            Assert.assertEquals(-1L, member.firstAssignedAtMs);
        }
    }

    @Test
    public void idleMemberOnSinglePartitionTopic() throws Exception {
        String test = "idleMemberOnSinglePartitionTopic";
        String image = KafkaTestInfrastructure.APACHE_KAFKA_4_4;
        String bootstrap = broker44Default();
        String topic = topic("idle");
        String group = group("idle");
        KafkaTestInfrastructure.createTopic(bootstrap, topic, 1);

        List<Member> members = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                members.add(Member.start("m" + i, consumerProps(bootstrap, group, CONSUMER, "idle-" + i), topic));
            }
            await().atMost(POLL_BUDGET).pollInterval(Duration.ofMillis(200)).until(() ->
                    members.stream().anyMatch(m -> m.error != null)
                            || (members.stream().filter(m -> m.assignment.size() == 1).count() == 1
                                && describe(bootstrap, group).members().size() == 3));
            Thread.sleep(10_000L); // idle members must stay quiet, not fail later
            for (Member m : members) {
                report(test, image, "member " + m.name, m);
            }
            ConsumerGroupDescription description = describe(bootstrap, group);
            log(test, image, "group: " + summary(description));

            for (Member m : members) {
                Assert.assertNull(chain(m.error), m.error);
            }
            Assert.assertEquals(1, members.stream().filter(m -> m.assignment.size() == 1).count());
            Assert.assertEquals(2, members.stream().filter(m -> m.assignment.isEmpty()).count());
            Assert.assertEquals(3, description.members().size());
            Assert.assertEquals(GroupType.CONSUMER, description.type());
        } finally {
            for (Member m : members) {
                m.close();
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Brokers
    // ------------------------------------------------------------------------------------------

    private static String broker40Default() {
        return broker("4.0-bidirectional", KafkaTestInfrastructure.APACHE_KAFKA_4_0, null);
    }

    private static String broker40Disabled() {
        return broker("4.0-disabled", KafkaTestInfrastructure.APACHE_KAFKA_4_0, "disabled");
    }

    private static String broker44Default() {
        return broker("4.4-bidirectional", KafkaTestInfrastructure.APACHE_KAFKA_4_4, null);
    }

    private static String broker44Disabled() {
        return broker("4.4-disabled", KafkaTestInfrastructure.APACHE_KAFKA_4_4, "disabled");
    }

    private static String broker44Upgrade() {
        return broker("4.4-upgrade", KafkaTestInfrastructure.APACHE_KAFKA_4_4, "upgrade");
    }

    /**
     * Starts (once) a broker with {@link KafkaTestInfrastructure#FAST_GROUP_TIMEOUTS} and, if given,
     * a migration policy, then checks that the broker really runs with that configuration: the
     * image accepts any {@code KAFKA_*} variable without validating it.
     */
    private static synchronized String broker(String key, String image, String migrationPolicy) {
        KafkaContainer container = BROKERS.get(key);
        if (container == null) {
            Map<String, String> env = new HashMap<>(KafkaTestInfrastructure.FAST_GROUP_TIMEOUTS);
            if (migrationPolicy != null) {
                env.put("KAFKA_GROUP_CONSUMER_MIGRATION_POLICY", migrationPolicy);
            }
            container = KafkaTestInfrastructure.startKraftBroker(image, env);
            BROKERS.put(key, container);
            Map<String, String> effective = effectiveGroupConfig(container.getBootstrapServers());
            log("broker", image, key + " effective " + effective + " group.version="
                    + groupVersion(container.getBootstrapServers()));
            Assert.assertEquals(migrationPolicy == null ? "bidirectional" : migrationPolicy,
                    effective.get("group.consumer.migration.policy"));
            Assert.assertEquals("10000", effective.get("group.consumer.session.timeout.ms"));
            Assert.assertEquals("2000", effective.get("group.consumer.heartbeat.interval.ms"));
        }
        return container.getBootstrapServers();
    }

    static Map<String, String> effectiveGroupConfig(String bootstrap) {
        try (Admin admin = admin(bootstrap)) {
            String nodeId = String.valueOf(admin.describeCluster().nodes().get().iterator().next().id());
            ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, nodeId);
            Config config = admin.describeConfigs(Collections.singletonList(resource)).all().get().get(resource);
            Map<String, String> result = new LinkedHashMap<>();
            for (String name : new String[] {"group.consumer.migration.policy",
                    "group.consumer.session.timeout.ms", "group.consumer.min.session.timeout.ms",
                    "group.consumer.heartbeat.interval.ms", "group.consumer.min.heartbeat.interval.ms",
                    "group.coordinator.rebalance.protocols", "group.consumer.max.size"}) {
                result.put(name, config.get(name) == null ? null : config.get(name).value());
            }
            return result;
        } catch (Exception e) {
            throw new IllegalStateException("describeConfigs failed: " + chain(e), e);
        }
    }

    static String groupVersion(String bootstrap) {
        try (Admin admin = admin(bootstrap)) {
            FeatureMetadata features = admin.describeFeatures().featureMetadata().get();
            FinalizedVersionRange range = features.finalizedFeatures().get("group.version");
            return range == null ? "absent" : String.valueOf(range.maxVersionLevel());
        } catch (Exception e) {
            throw new IllegalStateException("describeFeatures failed: " + chain(e), e);
        }
    }

    /** Tries SAFE_DOWNGRADE first, then UNSAFE_DOWNGRADE; returns which worked and why the other did not. */
    static String downgradeGroupVersionToZero(String bootstrap) throws Exception {
        try (Admin admin = admin(bootstrap)) {
            try {
                admin.updateFeatures(Collections.singletonMap("group.version",
                        new FeatureUpdate((short) 0, FeatureUpdate.UpgradeType.SAFE_DOWNGRADE)),
                        new UpdateFeaturesOptions()).all().get();
                return "SAFE_DOWNGRADE accepted";
            } catch (Exception safe) {
                admin.updateFeatures(Collections.singletonMap("group.version",
                        new FeatureUpdate((short) 0, FeatureUpdate.UpgradeType.UNSAFE_DOWNGRADE)),
                        new UpdateFeaturesOptions()).all().get();
                return "SAFE_DOWNGRADE refused (" + chain(safe) + "), UNSAFE_DOWNGRADE accepted";
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------

    private static Properties consumerProps(String bootstrap, String group, String protocol, String instanceId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol);
        // adapter default commitStrategy=BATCH_COMPLETE -> no auto-commit
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        if (CLASSIC.equals(protocol)) {
            // like CpiKafkaPlusConsumer.buildConsumerProperties
            props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
            props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, CLASSIC_SESSION_TIMEOUT_MS);
            props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, CLASSIC_SESSION_TIMEOUT_MS / 3);
        }
        if (instanceId != null) {
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        }
        return props;
    }

    private static Admin admin(String bootstrap) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000);
        return Admin.create(props);
    }

    private static ConsumerGroupDescription describe(String bootstrap, String group) {
        try (Admin admin = admin(bootstrap)) {
            return admin.describeConsumerGroups(Collections.singletonList(group))
                    .describedGroups().get(group).get();
        } catch (Exception e) {
            throw new IllegalStateException("describeConsumerGroups failed: " + chain(e), e);
        }
    }

    private static String summary(ConsumerGroupDescription description) {
        StringBuilder sb = new StringBuilder();
        sb.append("type=").append(description.type()).append(" state=").append(description.groupState())
                .append(" assignor=").append(description.partitionAssignor()).append(" members=[");
        for (MemberDescription member : description.members()) {
            sb.append(member.groupInstanceId().orElse("-"))
                    .append("{upgraded=").append(member.upgraded().map(String::valueOf).orElse("?"))
                    .append(", epoch=").append(member.memberEpoch().map(String::valueOf).orElse("?"))
                    .append(", partitions=").append(member.assignment().topicPartitions().size())
                    .append("} ");
        }
        return sb.append("]").toString();
    }

    /**
     * Samples the group and the members every 250 ms for {@code duration} and returns one entry per
     * change (time since start, group type/state/members, and per member its assignment size and
     * error class). Stops early once every member has failed or {@code stopWhen} holds.
     */
    private static List<String> observe(String bootstrap, String group, Duration duration,
            BooleanSupplier stopWhen, Member... members) throws InterruptedException {
        List<String> timeline = new ArrayList<>();
        String last = null;
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < duration.toMillis()) {
            StringBuilder state = new StringBuilder();
            try {
                ConsumerGroupDescription d = describe(bootstrap, group);
                state.append(d.type()).append('/').append(d.groupState()).append(" members=");
                for (MemberDescription m : d.members()) {
                    state.append(m.groupInstanceId().orElse("-")).append(m.upgraded().orElse(false) ? "(consumer)" : "(classic)")
                            .append(':').append(m.assignment().topicPartitions().size()).append(' ');
                }
            } catch (IllegalStateException e) {
                state.append("describe failed ");
            }
            boolean allFailed = true;
            for (Member m : members) {
                state.append("| ").append(m.name).append(" assigned=").append(m.assignment.size())
                        .append(" error=").append(m.error == null ? "-" : m.error.getClass().getSimpleName()).append(' ');
                allFailed &= m.error != null;
            }
            String current = state.toString();
            if (!current.equals(last)) {
                timeline.add("+" + (System.currentTimeMillis() - start) + "ms " + current);
                last = current;
            }
            if (allFailed || stopWhen.getAsBoolean()) {
                break;
            }
            Thread.sleep(250L);
        }
        return timeline;
    }

    private static void produce(String bootstrap, String topic, String prefix, int count) {
        List<String> keys = new ArrayList<>();
        List<String> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            keys.add(prefix + "-k" + i);
            values.add(prefix + "-v" + i);
        }
        KafkaTestInfrastructure.produceStringMessages(bootstrap, topic, keys, values);
    }

    private static String topic(String scenario) {
        return "it-gp-" + scenario + "-" + System.nanoTime();
    }

    private static String group(String scenario) {
        return "grp-gp-" + scenario + "-" + System.nanoTime();
    }

    /**
     * Asserts the observed failure: exactly {@code type}, no cause (every failure seen so far is a
     * single exception built from the broker's error code), and, if given, exactly {@code message}.
     */
    private static void assertFailure(Throwable error, Class<? extends Throwable> type, String message) {
        Assert.assertNotNull("expected a " + type.getSimpleName(), error);
        Assert.assertEquals(chain(error), type, error.getClass());
        Assert.assertNull("no cause expected: " + chain(error), error.getCause());
        if (message != null) {
            Assert.assertEquals(message, error.getMessage());
        }
    }

    /** Every link of the cause chain with its message, outermost first. */
    static String chain(Throwable error) {
        if (error == null) {
            return "none";
        }
        StringBuilder sb = new StringBuilder();
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (sb.length() > 0) {
                sb.append(" <- caused by ");
            }
            sb.append(t.getClass().getName()).append(": ").append(t.getMessage());
        }
        return sb.toString();
    }

    private static void report(String test, String image, String label, Member member) {
        log(test, image, label + " | error after " + member.errorAtMs + " ms: " + chain(member.error)
                + " | firstAssignedAt=" + member.firstAssignedAtMs + " ms | assignment=" + member.assignment
                + " | records=" + member.records.get()
                + (member.closeError == null ? "" : " | close error: " + chain(member.closeError)));
    }

    private static void log(String test, String image, String text) {
        System.out.println("CHARACTERIZATION | " + test + " | " + image + " | " + text);
    }

    /**
     * Starts fresh members one after another until one gets a partition or the budget is spent,
     * so a refusal can be told apart from a cooldown (the first attempt fails, a later one joins).
     */
    private static Attempts joinWithRetries(Supplier<Member> factory, long budgetMs, long holdMs)
            throws InterruptedException {
        Attempts attempts = new Attempts();
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < budgetMs) {
            long attemptStart = System.currentTimeMillis() - start;
            Member member = factory.get();
            try {
                member.awaitErrorOrAssignment(Duration.ofSeconds(15));
                if (member.error == null && !member.assignment.isEmpty()) {
                    attempts.succeededAtMs = System.currentTimeMillis() - start;
                    attempts.lines.add("+" + attemptStart + " ms: joined, assignment=" + member.assignment);
                    attempts.successful = member;
                    // Keep it polling past the old incarnation's session timeout: a takeover that is
                    // undone when the old registration expires would only show up here.
                    member.awaitError(Duration.ofMillis(holdMs));
                    attempts.heldMs = holdMs;
                    attempts.heldError = member.error;
                    attempts.heldAssignment = member.assignment;
                    return attempts;
                }
                attempts.lines.add("+" + attemptStart + " ms: " + (member.error == null
                        ? "no assignment within 15 s" : "after " + member.errorAtMs + " ms " + chain(member.error)));
                if (attempts.firstError == null) {
                    attempts.firstError = member.error;
                }
            } finally {
                if (attempts.successful != member) {
                    member.close();
                }
            }
            Thread.sleep(1_000L);
        }
        return attempts;
    }

    private static final class Attempts {
        final List<String> lines = new ArrayList<>();
        long succeededAtMs = -1;
        Throwable firstError;
        Member successful;
        long heldMs;
        Throwable heldError;
        Set<TopicPartition> heldAssignment = Collections.emptySet();

        void report(String test, String image, String label) {
            log(test, image, label + " | succeededAt=" + succeededAtMs + " ms | attempts=" + lines
                    + " | after holding " + heldMs + " ms: error=" + chain(heldError) + " assignment=" + heldAssignment);
            if (successful != null) {
                successful.close();
            }
        }

        @Override
        public String toString() {
            return lines.toString();
        }
    }

    /**
     * One consumer polling on its own thread (a KafkaConsumer is single-threaded: it is created,
     * polled and closed on that thread). Stops at the first exception and keeps it.
     */
    private static final class Member implements AutoCloseable {
        final String name;
        final AtomicInteger records = new AtomicInteger();
        private final Properties props;
        private final String topic;
        private final long startedAt = System.currentTimeMillis();
        private final Thread thread;
        private volatile boolean running = true;
        volatile Throwable error;
        volatile long errorAtMs = -1;
        volatile long firstAssignedAtMs = -1;
        volatile Set<TopicPartition> assignment = Collections.emptySet();
        volatile Throwable closeError;

        private Member(String name, Properties props, String topic) {
            this.name = name;
            this.props = props;
            this.topic = topic;
            this.thread = new Thread(this::run, "gp-it-" + name);
            this.thread.setDaemon(true);
        }

        static Member start(String name, Properties props, String topic) {
            Member member = new Member(name, props, topic);
            member.thread.start();
            return member;
        }

        private void run() {
            KafkaConsumer<String, String> consumer = null;
            try {
                consumer = new KafkaConsumer<>(props);
                consumer.subscribe(Collections.singletonList(topic));
                while (running) {
                    ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                    records.addAndGet(polled.count());
                    Set<TopicPartition> current = new HashSet<>(consumer.assignment());
                    assignment = current;
                    if (!current.isEmpty() && firstAssignedAtMs < 0) {
                        firstAssignedAtMs = System.currentTimeMillis() - startedAt;
                    }
                }
            } catch (Throwable t) {
                errorAtMs = System.currentTimeMillis() - startedAt;
                error = t;
            } finally {
                if (consumer != null) {
                    try {
                        consumer.close(Duration.ofSeconds(15)); // as CpiKafkaPlusConsumer.doStop
                    } catch (Throwable t) {
                        closeError = t;
                    }
                }
            }
        }

        void awaitAssignment(Duration timeout) {
            await().atMost(timeout).pollInterval(Duration.ofMillis(100))
                    .until(() -> error != null || !assignment.isEmpty());
            Assert.assertNull(name + " failed before its first assignment: " + chain(error), error);
        }

        void awaitRecords(int count, Duration timeout) {
            await().atMost(timeout).pollInterval(Duration.ofMillis(100))
                    .until(() -> error != null || records.get() >= count);
            Assert.assertNull(name + " failed: " + chain(error), error);
        }

        void awaitErrorOrAssignment(Duration timeout) {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline && error == null && assignment.isEmpty()) {
                sleepQuietly(100L);
            }
        }

        void awaitError(Duration timeout) {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline && error == null) {
                sleepQuietly(100L);
            }
        }

        @Override
        public void close() {
            running = false;
            try {
                thread.join(30_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private static void sleepQuietly(long ms) {
            try {
                Thread.sleep(ms);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
