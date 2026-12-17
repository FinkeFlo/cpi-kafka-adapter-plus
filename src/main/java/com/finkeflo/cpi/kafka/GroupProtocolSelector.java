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

/**
 * Holds the group protocol of one consumer start and allows a single fallback from
 * {@link GroupProtocol#CONSUMER} to {@link GroupProtocol#CLASSIC} (#326). There is no way back:
 * a consumer that fell back stays Classic until the next start creates a new selector.
 * Package-private.
 */
final class GroupProtocolSelector {

    // Volatile: written by the poll thread under the lock of fallBack, read without it by tests and
    // diagnostics on other threads.
    private volatile GroupProtocol current;
    private volatile String fallbackReason;

    GroupProtocolSelector(GroupProtocol initial) {
        this.current = initial;
    }

    GroupProtocol current() {
        return current;
    }

    /**
     * Switches to {@link GroupProtocol#CLASSIC} if the current protocol is
     * {@link GroupProtocol#CONSUMER}.
     *
     * @param reason why the consumer protocol cannot be used, kept for {@link #fallbackReason()}
     * Synchronized, so that the check and the switch are one step: of two concurrent callers only
     * one switches, independent of which thread calls.
     *
     * @return {@code true} if this call switched the protocol, {@code false} if it already was Classic
     */
    synchronized boolean fallBack(String reason) {
        if (current != GroupProtocol.CONSUMER) {
            return false;
        }
        fallbackReason = reason;
        current = GroupProtocol.CLASSIC;
        return true;
    }

    /** The reason of the fallback, or {@code null} if there was none. */
    String fallbackReason() {
        return fallbackReason;
    }
}
