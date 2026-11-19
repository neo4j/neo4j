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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.regex.Pattern;

public final class PayloadRedactor {
    private static final Set<String> SECRET_FIELDS =
            Set.of("new_token", "token", "private_key", "privateKey", "migration_token", "uploadUrl");
    private static final Pattern URL_QUERY = Pattern.compile("(https?://[^\\s\"?]+)\\?[^\\s\"]*");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static String redact(byte[] body) {
        try {
            JsonNode node = MAPPER.readTree(body);
            redactNode(node);
            return URL_QUERY.matcher(MAPPER.writeValueAsString(node)).replaceAll("$1?<redacted>");
        } catch (IOException e) {
            Logger.getNeo4jLogger().error(e.getMessage(), e);
            return URL_QUERY.matcher(new String(body)).replaceAll("$1?<redacted>");
        }
    }

    public static String redactPayloadForLog(String payload) {
        if (Logger.isPayloadLoggingEnabled()) {
            return redact(payload.getBytes(StandardCharsets.UTF_8));
        }

        return payload;
    }

    private static void redactNode(JsonNode node) {
        if (node instanceof ObjectNode) {
            var obj = (ObjectNode) node;
            obj.fieldNames().forEachRemaining(name -> {
                if (SECRET_FIELDS.contains(name)) {
                    obj.put(name, "<redacted>");
                }
            });
            obj.elements().forEachRemaining(PayloadRedactor::redactNode);
        } else if (node instanceof ArrayNode) {
            var arr = (ArrayNode) node;
            arr.elements().forEachRemaining(PayloadRedactor::redactNode);
        }
    }
}
