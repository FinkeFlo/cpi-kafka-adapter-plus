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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.camel.Processor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * A sender member for integration tests that run several members of one group in a single JVM:
 * every member gets its own static {@code group.instance.id} (otherwise {@link NodeIdentity} gives
 * all of them the same one, or none), and can be held on a group protocol and record what its
 * rebalance callbacks saw.
 *
 * <p>A forced protocol is set on the first consumer build of every start, before the properties
 * are built, so it holds from the first poll on and survives {@code doStart()}, which resets the
 * protocol of every start. A later build of the same start (fallback, reconnect) keeps the
 * selector's state.
 */
class AdapterMember extends CpiKafkaPlusConsumer {

    final String instanceId;
    /** Rebalance callbacks in order: {@code ASSIGNED [..]}, {@code REVOKED [..]}, {@code LOST [..]}. */
    final List<String> rebalances = new CopyOnWriteArrayList<>();
    final List<TopicPartition> revoked = new CopyOnWriteArrayList<>();
    final List<TopicPartition> lost = new CopyOnWriteArrayList<>();
    /** One entry per {@code onAssigned} call, also for an empty assignment. */
    final List<Collection<TopicPartition>> assigned = new CopyOnWriteArrayList<>();
    private final GroupProtocol forced;
    private final Map<String, Object> overrides;
    private volatile boolean forcedThisStart;

    AdapterMember(CpiKafkaPlusEndpoint endpoint, String instanceId, Processor processor, GroupProtocol forced,
            Map<String, Object> overrides) {
        super(endpoint, processor);
        this.instanceId = instanceId;
        this.forced = forced;
        this.overrides = new HashMap<>(overrides);
    }

    /** A member on the adapter's own schedule: first tick at once, then at the keep-alive cadence. */
    static AdapterMember scheduled(CpiKafkaPlusEndpoint endpoint, String instanceId, Processor processor,
            GroupProtocol forced, Map<String, Object> overrides) {
        AdapterMember member = new AdapterMember(endpoint, instanceId, processor, forced, overrides);
        member.setInitialDelay(0);
        member.setDelay(CpiKafkaPlusConsumer.computeSchedulerDelaySeconds(endpoint.getPollingIntervalSeconds()) * 1000);
        member.setUseFixedDelay(true);
        return member;
    }

    static AdapterMember scheduled(CpiKafkaPlusEndpoint endpoint, String instanceId, Processor processor) {
        return scheduled(endpoint, instanceId, processor, null, Collections.<String, Object>emptyMap());
    }

    @Override
    protected void doStart() throws Exception {
        forcedThisStart = false;
        super.doStart();
    }

    @Override
    Properties buildConsumerProperties() {
        if (forced != null && !forcedThisStart) {
            forcedThisStart = true;
            useGroupProtocolForTest(forced);
        }
        Properties props = super.buildConsumerProperties();
        props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        props.putAll(overrides);
        return props;
    }

    @Override
    RebalanceLogger.RebalanceCommitHook rebalanceCommitHook() {
        RebalanceLogger.RebalanceCommitHook hook = super.rebalanceCommitHook();
        return new RebalanceLogger.RebalanceCommitHook() {
            @Override
            public void onRevoked(Collection<TopicPartition> partitions) {
                rebalances.add("REVOKED " + partitions);
                revoked.addAll(partitions);
                hook.onRevoked(partitions);
            }

            @Override
            public void onLost(Collection<TopicPartition> partitions) {
                rebalances.add("LOST " + partitions);
                lost.addAll(partitions);
                hook.onLost(partitions);
            }

            @Override
            public void onAssigned(Collection<TopicPartition> partitions) {
                rebalances.add("ASSIGNED " + partitions);
                assigned.add(Collections.unmodifiableList(new java.util.ArrayList<>(partitions)));
                hook.onAssigned(partitions);
            }
        };
    }

    /** Whether the current client has joined its group (the private {@code joinedOnce}). */
    boolean joinedOnce() {
        return (Boolean) field("joinedOnce");
    }

    /** The current client, {@code null} between a close and the next build. */
    @SuppressWarnings("unchecked")
    KafkaConsumer<byte[], byte[]> client() {
        return (KafkaConsumer<byte[], byte[]>) field("kafkaConsumer");
    }

    /**
     * What a reconnect after repeated poll failures does to the client
     * ({@code maybeReconnectAfterPollFailure}): close it with {@code closeConsumerQuietly()} and
     * rebuild it on the next tick. Only for a member whose ticks run on the calling thread.
     */
    void closeForReconnect() throws Exception {
        Method close = CpiKafkaPlusConsumer.class.getDeclaredMethod("closeConsumerQuietly");
        close.setAccessible(true);
        close.invoke(this);
        Field initialized = CpiKafkaPlusConsumer.class.getDeclaredField("initialized");
        initialized.setAccessible(true);
        initialized.setBoolean(this, false);
    }

    /**
     * Makes the next tick an emit cycle, as if the polling interval had passed (the private
     * {@code lastEmitTimeMs} back to "never emitted"). Only for a member whose ticks run on the
     * calling thread.
     */
    void forceNextEmit() throws Exception {
        Field lastEmit = CpiKafkaPlusConsumer.class.getDeclaredField("lastEmitTimeMs");
        lastEmit.setAccessible(true);
        lastEmit.setLong(this, 0L);
    }

    private Object field(String name) {
        try {
            Field field = CpiKafkaPlusConsumer.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(this);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
