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

/**
 * How an input ends its rows. The scan reads both the same way - it splits rows at the newline, and a quote is
 * judged by the byte before it, never by a carriage return after it - so this only tells whoever decodes a
 * field whether a trailing carriage return belongs to the value.
 */
public enum LineEnding {
    /** Rows end with a newline. A carriage return anywhere is data. */
    LF,
    /** Rows end with a carriage return and a newline. */
    CRLF
}
