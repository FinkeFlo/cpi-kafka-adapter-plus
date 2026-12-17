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

import java.util.Locale;

import javax.net.ssl.SSLHandshakeException;

import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InconsistentGroupProtocolException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.errors.UnsupportedVersionException;

/**
 * Sorts a failed poll of the sender's Kafka consumer ({@link CpiKafkaPlusConsumer}) into the
 * {@link Kind} that decides how the consumer reacts. Moved out of the consumer, whose emit poll and
 * keep-alive polls (between two emit cycles and during an auto-pause) all switch on
 * {@link #classify}; the handler of each kind, and what each poll does with {@link Kind#OTHER}, stay
 * in the consumer. Every poll passes every {@link Throwable} (#243). Does not log. Package-private.
 */
final class PollFailureClassifier {

    /** What a failed poll is. The consumer has one handler for each kind except {@link #OTHER}. */
    enum Kind {
        /** Rejected credentials, permissions or certificates: polling stops until a redeploy. */
        NON_RETRYABLE,
        /**
         * The broker cannot take this consumer under {@link GroupProtocol#CONSUMER} (KIP-848, #326):
         * the consumer falls back to {@link GroupProtocol#CLASSIC}, once per start.
         */
        PROTOCOL_UNSUPPORTED,
        /** Another member holds this consumer's static {@code group.instance.id}: polling cools down. */
        FENCED,
        /** An adapter update replaced the class space of the route (issue #148): polling stops. */
        CLASS_SPACE_GONE,
        /**
         * Under {@link GroupProtocol#CONSUMER}, the broker answered the group heartbeat with an error
         * the client cannot recover from: the client is rebuilt (#326).
         */
        CLIENT_FAILED,
        /** Anything else; the emit poll and the keep-alive polls each handle it their own way. */
        OTHER
    }

    /*
     * Messages of the GroupIdNotFoundException the broker answers a consumer-protocol heartbeat with.
     * Kafka 4.0 and 4.4 send them identically (#326, findings of Task 1). The class alone does not
     * tell them apart: a third message, "Consumer group <g> not found.", means the group was deleted.
     */
    /**
     * Start of every message with which the broker refuses to upgrade the running Classic group of
     * this consumer to a consumer group ({@code GroupMetadataManager.validateOnlineUpgrade} and
     * {@code convertToConsumerGroup}, identical in Kafka 4.0 and 4.4): "Cannot upgrade classic group
     * &lt;g&gt; to consumer group because" online upgrade is disabled, the group does not use the
     * consumer embedded protocol, the group size exceeds the consumer group maximum size
     * ({@code group.consumer.max.size}), the embedded consumer protocol is malformed, or an
     * unsupported custom assignor is in use.
     */
    private static final String CANNOT_UPGRADE_CLASSIC_GROUP = "cannot upgrade classic group";
    /**
     * "Group <g> is not a consumer group.": a still running Classic incarnation with the same
     * static id took the group back from this consumer-protocol member.
     */
    private static final String NOT_A_CONSUMER_GROUP = "is not a consumer group";

    private PollFailureClassifier() {
    }

    /**
     * The kind of a failed poll of a Classic consumer that has joined its group; see
     * {@link #classify(Throwable, Class, GroupProtocol, boolean)}.
     */
    static Kind classify(Throwable failure, Class<?> routeClass) {
        return classify(failure, routeClass, GroupProtocol.CLASSIC, true);
    }

    /**
     * The kind of a failed poll: {@link Kind#NON_RETRYABLE}, then {@link Kind#PROTOCOL_UNSUPPORTED},
     * then {@link Kind#FENCED}, then {@link Kind#CLASS_SPACE_GONE}, then {@link Kind#CLIENT_FAILED}
     * are checked, and the first match wins. A failure whose cause chain holds both rejected credentials and a fenced member is
     * therefore {@link Kind#NON_RETRYABLE}.
     *
     * @param routeClass a class of the running route; its loader tells whether an adapter update
     *                   has replaced the route's bundle revision
     *                   (see {@link ClassSpaceFaults#isOnStaleClassSpace})
     * @param protocol   the group protocol the failed client was built with
     * @param joinedOnce whether the failed client has joined its group at least once
     */
    static Kind classify(Throwable failure, Class<?> routeClass, GroupProtocol protocol, boolean joinedOnce) {
        if (isNonRetryablePollFailure(failure)) {
            return Kind.NON_RETRYABLE;
        }
        if (findProtocolUnsupportedCause(failure, protocol, joinedOnce) != null) {
            return Kind.PROTOCOL_UNSUPPORTED;
        }
        if (findFencedCause(failure, protocol) != null) {
            return Kind.FENCED;
        }
        if (isClassSpaceGoneFailure(failure, routeClass)) {
            return Kind.CLASS_SPACE_GONE;
        }
        if (findClientFailedCause(failure, protocol) != null) {
            return Kind.CLIENT_FAILED;
        }
        return Kind.OTHER;
    }

    /**
     * Returns {@code true} when the poll failure is caused by a permanent configuration or
     * access problem that cannot heal via reconnects alone. Walks the full cause chain because
     * Kafka often wraps the effective broker error inside transport/runtime exceptions.
     * Unknown failures deliberately default to retryable to avoid false-positive permanent stops.
     */
    static boolean isNonRetryablePollFailure(Throwable failure) {
        return findNonRetryablePollFailureCause(failure) != null;
    }

    /**
     * Detects the class-space break of issue #148 on the poll path: either the OSGi
     * "bundle wiring ... no longer valid" text, or a class/link/native-library fault while this
     * route's loader belongs to a bundle revision an adapter update has already replaced.
     */
    private static boolean isClassSpaceGoneFailure(Throwable failure, Class<?> routeClass) {
        return ClassSpaceFaults.isOnStaleClassSpace(failure, routeClass);
    }

    /**
     * The first link of the cause chain, from the outside in, that makes the failure
     * non-retryable, or {@code null} when there is none. The consumer names its class in the
     * message of the policy error ({@link CpiKafkaPlusConsumer#buildStoppedByErrorPolicyException}).
     */
    static Throwable findNonRetryablePollFailureCause(Throwable failure) {
        for (Throwable current : CauseChain.of(failure)) {
            // AuthenticationException covers SaslAuthenticationException and SslAuthenticationException.
            if (current instanceof AuthenticationException
                    || current instanceof AuthorizationException
                    || current instanceof SSLHandshakeException) {
                return current;
            }
        }
        return null;
    }

    /**
     * The first link of the cause chain that shows the broker cannot take this consumer under
     * {@link GroupProtocol#CONSUMER}, or {@code null}. Only under that protocol: an
     * {@link UnsupportedVersionException} with any message (the cluster lacks KIP-848, or the
     * client found the API missing), or, before the first join, a {@link GroupIdNotFoundException}
     * whose message starts with "Cannot upgrade classic group": the broker does not upgrade the
     * existing Classic group online, for whichever of its reasons.
     */
    static Throwable findProtocolUnsupportedCause(Throwable failure, GroupProtocol protocol, boolean joinedOnce) {
        if (protocol != GroupProtocol.CONSUMER) {
            return null;
        }
        for (Throwable current : CauseChain.of(failure)) {
            if (current instanceof UnsupportedVersionException) {
                return current;
            }
            if (!joinedOnce && current instanceof GroupIdNotFoundException
                    && messageStartsWith(current, CANNOT_UPGRADE_CLASSIC_GROUP)) {
                return current;
            }
        }
        return null;
    }

    /**
     * The first link of the cause chain that shows another member holding this consumer's static
     * {@code group.instance.id}, or {@code null}: a {@link FencedInstanceIdException} or
     * {@link UnreleasedInstanceIdException} under either protocol, and under
     * {@link GroupProtocol#CONSUMER} also a {@link GroupIdNotFoundException} saying the group is no
     * consumer group (a Classic incarnation with the same static id took it back).
     */
    static Throwable findFencedCause(Throwable failure, GroupProtocol protocol) {
        for (Throwable current : CauseChain.of(failure)) {
            if (current instanceof FencedInstanceIdException || current instanceof UnreleasedInstanceIdException) {
                return current;
            }
            if (protocol == GroupProtocol.CONSUMER && current instanceof GroupIdNotFoundException
                    && messageContains(current, NOT_A_CONSUMER_GROUP)) {
                return current;
            }
        }
        return null;
    }

    /**
     * The first link of the cause chain that ends a {@link GroupProtocol#CONSUMER} client for good,
     * or {@code null}: a broker error ({@link ApiException}) that is no {@link RetriableException}.
     * The client of kafka-clients 4.4 throws such a heartbeat error from one poll only and then
     * stays in its terminal FATAL state, in which every later poll returns no records without
     * throwing; only a new client joins again. Examples are a deleted group
     * ({@link GroupIdNotFoundException} "Consumer group &lt;g&gt; not found."), a full group and an
     * unknown error code. A record error is no broker error and stays with its own handling.
     * Under {@link GroupProtocol#CLASSIC} always {@code null}: that client rejoins by itself.
     */
    static Throwable findClientFailedCause(Throwable failure, GroupProtocol protocol) {
        if (protocol != GroupProtocol.CONSUMER) {
            return null;
        }
        for (Throwable current : CauseChain.of(failure)) {
            if (current instanceof ApiException && !(current instanceof RetriableException)) {
                return current;
            }
        }
        return null;
    }

    /**
     * Detects an {@link InconsistentGroupProtocolException} anywhere in the cause chain: the group
     * refuses a member whose protocol differs from the group's.
     */
    static boolean isInconsistentGroupProtocolFailure(Throwable failure) {
        for (Throwable current : CauseChain.of(failure)) {
            if (current instanceof InconsistentGroupProtocolException) {
                return true;
            }
        }
        return false;
    }

    private static boolean messageStartsWith(Throwable t, String text) {
        String message = t.getMessage();
        return message != null && message.toLowerCase(Locale.ROOT).startsWith(text);
    }

    private static boolean messageContains(Throwable t, String text) {
        String message = t.getMessage();
        return message != null && message.toLowerCase(Locale.ROOT).contains(text);
    }
}
