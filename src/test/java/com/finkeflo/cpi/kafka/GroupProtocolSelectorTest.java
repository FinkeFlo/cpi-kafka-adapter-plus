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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class GroupProtocolSelectorTest {

    @Test
    public void fallsBackOnceFromConsumer() {
        GroupProtocolSelector s = new GroupProtocolSelector(GroupProtocol.CONSUMER);
        assertTrue(s.fallBack("unsupported"));
        assertEquals(GroupProtocol.CLASSIC, s.current());
        assertFalse(s.fallBack("again"));
        assertEquals("unsupported", s.fallbackReason());
    }

    @Test
    public void neverFallsBackFromClassic() {
        GroupProtocolSelector s = new GroupProtocolSelector(GroupProtocol.CLASSIC);
        assertFalse(s.fallBack("x"));
        assertEquals(GroupProtocol.CLASSIC, s.current());
        assertNull(s.fallbackReason());
    }

    @Test
    public void configValuesAreTheKafkaClientValues() {
        assertEquals("consumer", GroupProtocol.CONSUMER.configValue());
        assertEquals("classic", GroupProtocol.CLASSIC.configValue());
    }
}
