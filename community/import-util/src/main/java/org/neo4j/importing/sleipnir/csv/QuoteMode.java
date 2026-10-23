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
package org.neo4j.importing.sleipnir.csv;

/** Which quotes open or close a quoted field. */
public enum QuoteMode {
    /**
     * A quote counts where it opens a field, after a quote that counted, and anywhere inside a quoted field;
     * one inside unquoted text is data. See {@link SWARCsvStream}.
     */
    STRICT,
    /**
     * Every unescaped quote toggles the quoted state, wherever it is. This is how the scan read quotes before
     * {@link #STRICT} existed, and the block format importer depends on it: a quote inside unquoted text, as in
     * {@code ab"cd}, opens a quoted field there. Offset-emitting streams only - the dual-bitmask streams are
     * strict.
     */
    ANYWHERE
}
