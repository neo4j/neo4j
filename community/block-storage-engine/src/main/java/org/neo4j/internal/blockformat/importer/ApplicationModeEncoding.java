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
package org.neo4j.internal.blockformat.importer;

import org.neo4j.batchimport.api.input.ApplicationMode;

class ApplicationModeEncoding {
    static final byte MASK = 0b11;
    private static final byte MODE_CREATE = 0b01;
    private static final byte MODE_UPDATE = 0b10;
    private static final byte MODE_DELETE = 0b11;

    static byte encodeApplicationMode(ApplicationMode mode) {
        return switch (mode) {
            case CREATE -> MODE_CREATE;
            case UPDATE -> MODE_UPDATE;
            case DELETE -> MODE_DELETE;
        };
    }

    static ApplicationMode decodeApplicationMode(byte encodedMode) {
        return switch (encodedMode) {
            case MODE_CREATE -> ApplicationMode.CREATE;
            case MODE_UPDATE -> ApplicationMode.UPDATE;
            case MODE_DELETE -> ApplicationMode.DELETE;
            default -> throw new IllegalArgumentException(String.valueOf(encodedMode));
        };
    }
}
