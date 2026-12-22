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

import org.apache.camel.NoSuchEndpointException;

/**
 * An endpoint parameter this runtime does not know. Camel's own error puts the full endpoint URI in front
 * of the parameter names, twice, so the CPI monitor cuts the message off before it names them. This
 * message names them first. It extends {@link NoSuchEndpointException} because that is the one exception
 * {@code CamelContext.getEndpoint} passes on without wrapping it in a message that starts with the URI.
 */
public class UnknownParameterException extends NoSuchEndpointException {

    private static final long serialVersionUID = 1L;

    private final String reason;

    public UnknownParameterException(String uri, String reason) {
        super(uri, reason);
        this.reason = reason;
    }

    @Override
    public String getMessage() {
        return reason;
    }
}
