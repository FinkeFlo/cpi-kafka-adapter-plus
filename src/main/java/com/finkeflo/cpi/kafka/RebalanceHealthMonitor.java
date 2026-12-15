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

import java.util.ArrayDeque;
import java.util.Deque;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.Metric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A failed join need not invoke any rebalance listener. Observe the client's counters instead. */
final class RebalanceHealthMonitor {
    private static final Logger LOG = LoggerFactory.getLogger(RebalanceHealthMonitor.class);
    private static final int THRESHOLD = 3;
    private static final long WINDOW_MS = 600_000L;
    private static final long LOG_INTERVAL_MS = 300_000L;

    private final Deque<Long> failures = new ArrayDeque<>(THRESHOLD);
    private long nextLogMs;
    private long previousTotal;
    private long previousCompleted;
    private String instanceId;
    private Metric failed;
    private Metric completed;

    // Resolve the live counters once, not the whole metrics map on every streaming poll.
    void bind(Consumer<?, ?> consumer, String instanceId) {
        this.instanceId = instanceId;
        previousTotal = 0;
        previousCompleted = 0;
        failed = null;
        completed = null;
        try {
            for (Metric metric : consumer.metrics().values()) {
                String name = metric.metricName().name();
                if ("failed-rebalance-total".equals(name)) {
                    failed = metric;
                } else if ("rebalance-total".equals(name)) {
                    completed = metric;
                }
            }
        } catch (RuntimeException | LinkageError unavailable) {
            LOG.debug("Rebalance metrics unavailable", unavailable);
        }
    }

    void sample(Consumer<?, ?> consumer, CpiKafkaPlusEndpoint endpoint, long now) {
        if (consumer == null || failed == null) {
            return;
        }
        try {
            long total = ((Number) failed.metricValue()).longValue();
            long delta = total - previousTotal;
            previousTotal = total;
            if (completed != null) {
                long done = ((Number) completed.metricValue()).longValue();
                boolean succeeded = done > previousCompleted;
                previousCompleted = done;
                if (succeeded) {
                    // Failed attempts around a rebalance that completed are normal, e.g. in a rolling restart.
                    failures.clear();
                    return;
                }
            }
            if (delta <= 0) {
                return;
            }
            // Only the most recent three failures matter, even after a large counter jump.
            for (int i = 0; i < Math.min(delta, THRESHOLD); i++) {
                if (failures.size() == THRESHOLD) {
                    failures.removeFirst();
                }
                failures.addLast(now);
            }
            if (failures.size() == THRESHOLD && now - failures.getFirst() <= WINDOW_MS && now >= nextLogMs) {
                nextLogMs = now + LOG_INTERVAL_MS;
                AdapterDiagnostics.error(LOG, AdapterDiagnostics.event("consumer.rebalance.failing")
                        .with("topic", endpoint.getEffectiveTopic()).with("groupId", endpoint.getGroupId())
                        .with("instanceId", instanceId).with("failedTotal", total)
                        .with("windowMs", WINDOW_MS).with("threshold", THRESHOLD)
                        .with("rebalanceTotal", completed == null ? null : completed.metricValue())
                        .with("assignment", consumer.assignment())
                        .with("hint", "check group membership, committed offsets and poll gaps"));
            }
        } catch (RuntimeException | LinkageError unavailable) {
            // Diagnostics must never turn a successful poll into a failed one or mask its exception.
            LOG.debug("Cannot sample rebalance metrics", unavailable);
        }
    }
}
