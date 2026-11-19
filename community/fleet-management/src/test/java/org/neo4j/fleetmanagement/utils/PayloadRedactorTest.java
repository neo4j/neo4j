/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.fleetmanagement.utils;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.fleetmanagement.communication.model.ConfigurationResponse;
import org.neo4j.logging.Log;

class PayloadRedactorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @BeforeAll
    static void setup() {
        Logger.initLogger(mock(Log.class));
    }

    @AfterAll
    static void teardown() {
        Logger.setPayloadLoggingEnabled(false);
    }

    @Test
    void redactPayloadForLogOnlyWhenPayloadLoggingIsEnabled() throws JsonProcessingException {
        var configurationResponse = new ConfigurationResponse();
        configurationResponse.setNewToken("newToken");
        var payload = MAPPER.writeValueAsString(configurationResponse);

        Logger.setPayloadLoggingEnabled(true);
        var redacted = PayloadRedactor.redactPayloadForLog(payload);
        assertThat(redacted).contains("<redacted>");

        Logger.setPayloadLoggingEnabled(false);
        var asIs = PayloadRedactor.redactPayloadForLog(payload);
        assertThat(asIs).doesNotContain("<redacted>");
    }
}
