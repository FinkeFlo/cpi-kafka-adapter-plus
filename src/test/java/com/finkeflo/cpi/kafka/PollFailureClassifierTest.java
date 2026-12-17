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

import javax.net.ssl.SSLHandshakeException;

import org.apache.kafka.clients.consumer.NoOffsetForPartitionException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.GroupMaxSizeReachedException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.NotCoordinatorException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnsupportedAssignorException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InconsistentGroupProtocolException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.Assert;
import org.junit.Test;

import com.finkeflo.cpi.kafka.PollFailureClassifier.Kind;

/**
 * {@link PollFailureClassifier} without a consumer: the kind of each failure, the order in which the
 * kinds win, and the cause-chain walks behind them. What the emit poll and the keep-alive poll do
 * with each kind is pinned in {@link ConsumerPollFailureTest}.
 */
public class PollFailureClassifierTest {

    /** Outside OSGi no bundle revision is ever replaced, so only the wiring text marks a gone class space. */
    private static final Class<?> ROUTE = CpiKafkaPlusConsumer.class;

    /** The text OSGi puts into a class load over the purged revision of an updated adapter. */
    private static final String WIRING_GONE = "Unable to load class "
            + "'org.apache.kafka.clients.consumer.internals.ConsumerCoordinator$3' because the bundle wiring "
            + "for com.finkeflo.cpi.kafka.cpi-kafka-adapter-plus is no longer valid.";

    // --- classify: one kind per failure ---

    @Test
    public void rejectedCredentialsAreNonRetryable() {
        assertKind(Kind.NON_RETRYABLE, new SaslAuthenticationException("bad credentials"));
        assertKind(Kind.NON_RETRYABLE, new KafkaException("wrapped", new SSLHandshakeException("handshake failed")));
    }

    @Test
    public void aFencedInstanceIsFenced() {
        assertKind(Kind.FENCED, new FencedInstanceIdException("fenced"));
        assertKind(Kind.FENCED, new KafkaException("wrapped", new FencedInstanceIdException("fenced")));
    }

    @Test
    public void aGoneClassSpaceIsClassSpaceGone() {
        NoClassDefFoundError failure = new NoClassDefFoundError(
                "org/apache/kafka/clients/consumer/internals/ConsumerCoordinator$3");
        failure.initCause(new ClassNotFoundException(WIRING_GONE));

        assertKind(Kind.CLASS_SPACE_GONE, failure);
        assertKind(Kind.CLASS_SPACE_GONE, new KafkaException("Unexpected error in join group response",
                new ClassNotFoundException(WIRING_GONE)));
    }

    @Test
    public void anyOtherFailureIsOther() {
        assertKind(Kind.OTHER, new TimeoutException("broker timeout"));
        assertKind(Kind.OTHER, new KafkaException("wrapped", new RuntimeException("unknown")));
    }

    @Test
    public void aClassLoadingFaultWithoutTheWiringTextIsOtherOnACurrentClassSpace() {
        assertKind(Kind.OTHER, new NoClassDefFoundError("org/example/Missing"));
        assertKind(Kind.OTHER, new KafkaException("wrapped", new ClassNotFoundException("org.example.DoesNotExist")));
    }

    @Test
    public void noFailureIsOther() {
        assertKind(Kind.OTHER, null);
    }

    @Test(timeout = 10_000)
    public void aSelfCausedFailureIsOther() {
        assertKind(Kind.OTHER, new SelfCausedException());
    }

    // --- classify: a failure of more than one kind; the order of Kind wins, not the place in the chain ---

    @Test
    public void rejectedCredentialsWinOverAFencedInstance() {
        assertKind(Kind.NON_RETRYABLE, new SaslAuthenticationException("bad credentials",
                new FencedInstanceIdException("fenced")));
        assertKind(Kind.NON_RETRYABLE, new FencedInstanceIdException("fenced",
                new SaslAuthenticationException("bad credentials")));
    }

    @Test
    public void rejectedCredentialsWinOverAGoneClassSpace() {
        assertKind(Kind.NON_RETRYABLE, new SslAuthenticationException("SSL handshake failed",
                new ClassNotFoundException(WIRING_GONE)));
        assertKind(Kind.NON_RETRYABLE, new ClassNotFoundException(WIRING_GONE,
                new SslAuthenticationException("SSL handshake failed")));
    }

    @Test
    public void aFencedInstanceWinsOverAGoneClassSpace() {
        assertKind(Kind.FENCED, new FencedInstanceIdException("fenced", new ClassNotFoundException(WIRING_GONE)));
        assertKind(Kind.FENCED, new ClassNotFoundException(WIRING_GONE, new FencedInstanceIdException("fenced")));
    }

    // --- classify under a group protocol (#326): the one-time Classic fallback and its neighbours ---

    /** The broker messages of the GroupIdNotFoundException, observed identically on Kafka 4.0 and 4.4. */
    private static final String UPGRADE_DISABLED =
            "Cannot upgrade classic group g to consumer group because online upgrade is disabled.";
    private static final String NOT_A_CONSUMER_GROUP = "Group g is not a consumer group.";
    private static final String GROUP_NOT_FOUND = "Consumer group g not found.";

    @Test
    public void unsupportedVersionUnderConsumerIsProtocolUnsupported() {
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new KafkaException(new UnsupportedVersionException(
                "The cluster does not support the new CONSUMER group protocol. Set group.protocol=classic on "
                        + "the consumer configs to revert to the CLASSIC protocol until the cluster is upgraded.")),
                GroupProtocol.CONSUMER, false);
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new UnsupportedVersionException("no cause"),
                GroupProtocol.CONSUMER, true);
    }

    @Test
    public void unsupportedVersionWithoutStandardMessageFallsBack() {
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new UnsupportedVersionException("ConsumerGroupHeartbeat not supported"),
                GroupProtocol.CONSUMER, false);
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new UnsupportedVersionException((String) null),
                GroupProtocol.CONSUMER, false);
    }

    @Test
    public void unsupportedVersionUnderClassicIsOther() {
        assertKind(Kind.OTHER, new UnsupportedVersionException("not supported"), GroupProtocol.CLASSIC, false);
        // The two-argument classify is Classic after the first join.
        assertKind(Kind.OTHER, new UnsupportedVersionException("not supported"));
    }

    @Test
    public void authFailureWinsOverUnsupportedVersion() {
        assertKind(Kind.NON_RETRYABLE, new SaslAuthenticationException("bad credentials",
                new UnsupportedVersionException("not supported")), GroupProtocol.CONSUMER, false);
        assertKind(Kind.NON_RETRYABLE, new UnsupportedVersionException("not supported",
                new SaslAuthenticationException("bad credentials")), GroupProtocol.CONSUMER, false);
    }

    @Test
    public void upgradeDisabledBeforeFirstJoinFallsBack() {
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new GroupIdNotFoundException(UPGRADE_DISABLED),
                GroupProtocol.CONSUMER, false);
        assertKind(Kind.PROTOCOL_UNSUPPORTED, new KafkaException("wrapped",
                new GroupIdNotFoundException(UPGRADE_DISABLED.toUpperCase(java.util.Locale.ROOT))),
                GroupProtocol.CONSUMER, false);
    }

    /**
     * The broker's other refusals of the online upgrade (GroupMetadataManager.validateOnlineUpgrade and
     * convertToConsumerGroup, identical in Kafka 4.0 and 4.4): all start with "Cannot upgrade classic group".
     */
    private static final String[] OTHER_UPGRADE_REFUSALS = {
        "Cannot upgrade classic group g to consumer group because the group does not use the consumer "
                + "embedded protocol.",
        "Cannot upgrade classic group g to consumer group because the group size exceeds the consumer group "
                + "maximum size.",
        "Cannot upgrade classic group g to consumer group because the embedded consumer protocol is malformed.",
        "Cannot upgrade classic group g to consumer group because an unsupported custom assignor is in use. "
                + "Please refer to the documentation or switch to a default assignor before re-attempting the "
                + "upgrade.",
    };

    @Test
    public void everyRefusedUpgradeBeforeFirstJoinFallsBack() {
        for (String message : OTHER_UPGRADE_REFUSALS) {
            assertKind(Kind.PROTOCOL_UNSUPPORTED, new GroupIdNotFoundException(message), GroupProtocol.CONSUMER, false);
            assertKind(Kind.PROTOCOL_UNSUPPORTED, new KafkaException("wrapped", new GroupIdNotFoundException(message)),
                    GroupProtocol.CONSUMER, false);
        }
    }

    @Test
    public void everyRefusedUpgradeAfterJoinOrUnderClassicIsNoFallback() {
        for (String message : OTHER_UPGRADE_REFUSALS) {
            assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException(message), GroupProtocol.CONSUMER, true);
            assertKind(Kind.OTHER, new GroupIdNotFoundException(message), GroupProtocol.CLASSIC, false);
            assertKind(Kind.OTHER, new GroupIdNotFoundException(message), GroupProtocol.CLASSIC, true);
        }
    }

    @Test
    public void onlyTheStartOfTheMessageMarksARefusedUpgrade() {
        // The prefix elsewhere in the message, or in another exception class, is no refused upgrade.
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException("Consumer group g not found. Cannot upgrade "
                + "classic group g to consumer group because online upgrade is disabled."),
                GroupProtocol.CONSUMER, false);
        assertKind(Kind.CLIENT_FAILED, new InvalidRequestException(UPGRADE_DISABLED), GroupProtocol.CONSUMER, false);
    }

    @Test
    public void upgradeDisabledAfterJoinIsNotAFallback() {
        // After the join it ends the client like any other fatal group error, without a fallback.
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException(UPGRADE_DISABLED), GroupProtocol.CONSUMER, true);
        assertKind(Kind.OTHER, new GroupIdNotFoundException(UPGRADE_DISABLED), GroupProtocol.CLASSIC, false);
    }

    @Test
    public void groupNotFoundIsNoFallbackEvenBeforeFirstJoin() {
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException(GROUP_NOT_FOUND), GroupProtocol.CONSUMER, false);
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException(GROUP_NOT_FOUND), GroupProtocol.CONSUMER, true);
        assertKind(Kind.OTHER, new GroupIdNotFoundException(GROUP_NOT_FOUND), GroupProtocol.CLASSIC, true);
    }

    @Test
    public void groupIdNotFoundWithNullMessageIsNoFallback() {
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException((String) null), GroupProtocol.CONSUMER, false);
        assertKind(Kind.CLIENT_FAILED, new GroupIdNotFoundException((String) null), GroupProtocol.CONSUMER, true);
    }

    @Test
    public void notAConsumerGroupIsFenced() {
        assertKind(Kind.FENCED, new GroupIdNotFoundException(NOT_A_CONSUMER_GROUP), GroupProtocol.CONSUMER, false);
        assertKind(Kind.FENCED, new GroupIdNotFoundException(NOT_A_CONSUMER_GROUP), GroupProtocol.CONSUMER, true);
        assertKind(Kind.OTHER, new GroupIdNotFoundException(NOT_A_CONSUMER_GROUP), GroupProtocol.CLASSIC, true);
    }

    @Test
    public void unreleasedInstanceIdIsFenced() {
        UnreleasedInstanceIdException failure = new UnreleasedInstanceIdException("Static member m with instance "
                + "id g-0 cannot join the group because the instance id is owned by n member.");
        assertKind(Kind.FENCED, failure, GroupProtocol.CONSUMER, true);
        assertKind(Kind.FENCED, new KafkaException("wrapped", failure), GroupProtocol.CONSUMER, false);
        assertKind(Kind.FENCED, failure);
    }

    @Test
    public void networkAndGroupAuthorizationNeverFallBack() {
        for (boolean joinedOnce : new boolean[] {false, true}) {
            assertKind(Kind.OTHER, new TimeoutException("broker timeout"), GroupProtocol.CONSUMER, joinedOnce);
            assertKind(Kind.NON_RETRYABLE, new GroupAuthorizationException("not authorized"),
                    GroupProtocol.CONSUMER, joinedOnce);
            assertKind(Kind.CLIENT_FAILED, new InconsistentGroupProtocolException("incompatible protocols"),
                    GroupProtocol.CONSUMER, joinedOnce);
            assertKind(Kind.OTHER, new InconsistentGroupProtocolException("incompatible protocols"),
                    GroupProtocol.CLASSIC, joinedOnce);
        }
    }

    // --- fatal group errors under the consumer protocol: the client is rebuilt ---

    @Test
    public void fatalGroupErrorsEndAConsumerProtocolClient() {
        Throwable[] fatal = {
            new GroupMaxSizeReachedException("The consumer group has reached its maximum capacity of 1 members."),
            new InvalidRequestException("invalid request"),
            new UnsupportedAssignorException("unsupported assignor"),
            new UnknownServerException("an unknown error code"),
            new KafkaException("wrapped", new GroupIdNotFoundException(GROUP_NOT_FOUND)),
        };
        for (Throwable failure : fatal) {
            for (boolean joinedOnce : new boolean[] {false, true}) {
                assertKind(Kind.CLIENT_FAILED, failure, GroupProtocol.CONSUMER, joinedOnce);
                assertKind(Kind.OTHER, failure, GroupProtocol.CLASSIC, joinedOnce);
            }
        }
    }

    @Test
    public void retriableAndClientSideFailuresKeepTheClient() {
        Throwable[] kept = {
            new TimeoutException("broker timeout"),
            new NotCoordinatorException("not the coordinator"),
            new DisconnectException("disconnected"),
            new WakeupException(),
            new InterruptException("interrupted"),
            new RecordDeserializationException(RecordDeserializationException.DeserializationExceptionOrigin.VALUE,
                    new TopicPartition("orders", 0), 5L, 0L, TimestampType.CREATE_TIME, null, null,
                    new RecordHeaders(), "bad record", new IllegalStateException("bad")),
            new KafkaException("plain client failure"),
            new NoOffsetForPartitionException(new TopicPartition("orders", 0)),
        };
        for (Throwable failure : kept) {
            assertKind(Kind.OTHER, failure, GroupProtocol.CONSUMER, true);
        }
    }

    @Test
    public void theClientFailedCauseIsTheMatchingLink() {
        GroupIdNotFoundException gone = new GroupIdNotFoundException(GROUP_NOT_FOUND);
        Assert.assertSame(gone, PollFailureClassifier.findClientFailedCause(
                new KafkaException("wrapped", gone), GroupProtocol.CONSUMER));
        Assert.assertNull(PollFailureClassifier.findClientFailedCause(gone, GroupProtocol.CLASSIC));
        Assert.assertNull(PollFailureClassifier.findClientFailedCause(null, GroupProtocol.CONSUMER));
    }

    @Test
    public void theFencedCauseIsTheMatchingLink() {
        UnreleasedInstanceIdException unreleased = new UnreleasedInstanceIdException("owned");
        Assert.assertSame(unreleased, PollFailureClassifier.findFencedCause(
                new KafkaException("wrapped", unreleased), GroupProtocol.CLASSIC));
        GroupIdNotFoundException notConsumer = new GroupIdNotFoundException(NOT_A_CONSUMER_GROUP);
        Assert.assertSame(notConsumer, PollFailureClassifier.findFencedCause(notConsumer, GroupProtocol.CONSUMER));
        Assert.assertNull(PollFailureClassifier.findFencedCause(notConsumer, GroupProtocol.CLASSIC));
    }

    @Test
    public void inconsistentGroupProtocolIsDetectedInTheChain() {
        Assert.assertTrue(PollFailureClassifier.isInconsistentGroupProtocolFailure(new KafkaException("wrapped",
                new InconsistentGroupProtocolException("incompatible protocols"))));
        Assert.assertFalse(PollFailureClassifier.isInconsistentGroupProtocolFailure(
                new TimeoutException("broker timeout")));
        Assert.assertFalse(PollFailureClassifier.isInconsistentGroupProtocolFailure(null));
    }

    // --- the cause the consumer's policy error names ---

    @Test
    public void theNonRetryableCauseIsTheOutermostMatch() {
        SaslAuthenticationException outer = new SaslAuthenticationException("outer",
                new SslAuthenticationException("inner"));

        Assert.assertSame(outer, PollFailureClassifier.findNonRetryablePollFailureCause(
                new KafkaException("wrapped", outer)));
    }

    @Test
    public void anyOtherFailureHasNoNonRetryableCause() {
        Assert.assertNull(PollFailureClassifier.findNonRetryablePollFailureCause(
                new KafkaException("wrapped", new FencedInstanceIdException("fenced"))));
        Assert.assertNull(PollFailureClassifier.findNonRetryablePollFailureCause(null));
    }

    // --- isNonRetryablePollFailure ---

    @Test
    public void testIsNonRetryablePollFailureWithSaslAuthenticationException() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new SaslAuthenticationException("bad credentials")));
    }

    @Test
    public void testIsNonRetryablePollFailureWithTopicAuthorizationException() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new TopicAuthorizationException(java.util.Collections.singleton("topic-a"))));
    }

    @Test
    public void testIsNonRetryablePollFailureWithSslHandshakeCause() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new RuntimeException("wrapped", new SSLHandshakeException("handshake failed"))));
    }

    @Test
    public void testIsNonRetryablePollFailureWithWrappedAuthenticationCause() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new RuntimeException("wrapped",
                        new IllegalStateException("mid",
                                new SaslAuthenticationException("auth failed")))));
    }

    @Test
    public void testIsNonRetryablePollFailureWithPlainAuthenticationException() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new AuthenticationException("authentication failed")));
    }

    @Test
    public void testIsNonRetryablePollFailureWithSslAuthenticationException() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new SslAuthenticationException("SSL handshake failed")));
    }

    @Test
    public void testIsNonRetryablePollFailureWithGroupAuthorizationException() {
        Assert.assertTrue(PollFailureClassifier.isNonRetryablePollFailure(
                new GroupAuthorizationException("Not authorized to access group: group-a")));
    }

    @Test(timeout = 10_000)
    public void testIsNonRetryablePollFailureStopsAtASelfCausedThrowable() {
        Assert.assertFalse(PollFailureClassifier.isNonRetryablePollFailure(new SelfCausedException()));
    }

    @Test
    public void testIsNonRetryablePollFailureWithNull() {
        Assert.assertFalse(PollFailureClassifier.isNonRetryablePollFailure(null));
    }

    @Test
    public void testIsNonRetryablePollFailureWithTimeoutExceptionDefaultsToRetryable() {
        Assert.assertFalse(PollFailureClassifier.isNonRetryablePollFailure(
                new TimeoutException("broker timeout")));
    }

    @Test
    public void testIsNonRetryablePollFailureWithUnknownExceptionDefaultsToRetryable() {
        Assert.assertFalse(PollFailureClassifier.isNonRetryablePollFailure(
                new RuntimeException("unknown")));
    }

    // --- findFencedCause (the fenced checks of the former isFencedInstanceIdFailure) ---

    @Test
    public void aDirectFencedInstanceIdIsFenced() {
        FencedInstanceIdException fenced = new FencedInstanceIdException(
                "The broker rejected this static consumer since another consumer with the same "
                        + "group.instance.id has registered with a different member.id.");
        Assert.assertSame(fenced, PollFailureClassifier.findFencedCause(fenced, GroupProtocol.CLASSIC));
        assertKind(Kind.FENCED, fenced);
    }

    @Test
    public void aWrappedFencedInstanceIdIsFenced() {
        FencedInstanceIdException fenced = new FencedInstanceIdException("fenced");
        RuntimeException wrapped = new RuntimeException("wrapped", fenced);
        Assert.assertSame(fenced, PollFailureClassifier.findFencedCause(wrapped, GroupProtocol.CLASSIC));
        assertKind(Kind.FENCED, wrapped);
    }

    @Test
    public void anUnrelatedExceptionIsNotFenced() {
        Assert.assertNull(PollFailureClassifier.findFencedCause(new RuntimeException("unrelated"),
                GroupProtocol.CONSUMER));
    }

    @Test(timeout = 10_000)
    public void theFencedCheckStopsAtASelfCausedThrowable() {
        Assert.assertNull(PollFailureClassifier.findFencedCause(new SelfCausedException(), GroupProtocol.CONSUMER));
    }

    @Test
    public void aNullFailureIsNotFenced() {
        Assert.assertNull(PollFailureClassifier.findFencedCause(null, GroupProtocol.CONSUMER));
    }

    private static void assertKind(Kind expected, Throwable failure) {
        Assert.assertEquals(String.valueOf(failure), expected, PollFailureClassifier.classify(failure, ROUTE));
    }

    private static void assertKind(Kind expected, Throwable failure, GroupProtocol protocol, boolean joinedOnce) {
        Assert.assertEquals(failure + " under " + protocol + " joinedOnce=" + joinedOnce, expected,
                PollFailureClassifier.classify(failure, ROUTE, protocol, joinedOnce));
    }

    /** Reports itself as its own cause; a walk along the cause chain has to stop there. */
    private static final class SelfCausedException extends RuntimeException {
        SelfCausedException() {
            super("self-caused");
        }

        @Override
        public synchronized Throwable getCause() {
            return this;
        }
    }
}
