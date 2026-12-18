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
 * The consumer group protocol a sender consumer joins with: {@link #CONSUMER} is the KIP-848
 * protocol (broker-side assignment), {@link #CLASSIC} the JoinGroup/SyncGroup protocol with a
 * client-side assignor (#326). Package-private.
 */
enum GroupProtocol {
    CONSUMER("consumer"),
    CLASSIC("classic");

    private final String configValue;

    GroupProtocol(String configValue) {
        this.configValue = configValue;
    }

    /** The value of the client property {@code group.protocol}. */
    String configValue() {
        return configValue;
    }
}
