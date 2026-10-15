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
package org.neo4j.wal.enveloped;

import java.util.Objects;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.entry.LogFormat;

/**
 * Where an entry ends in the log: right after its last envelope, before any padding. A reader hands it back so that a
 * range can start after it, or end at it, without searching.
 */
public final class EntryEnd {
    final long index;
    final LogPosition position;
    final LogFormat logFormat;

    public EntryEnd(long index, LogPosition position, LogFormat logFormat) {
        this.index = index;
        this.position = position;
        this.logFormat = logFormat;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof EntryEnd other
                && index == other.index
                && position.equals(other.position)
                && logFormat.equals(other.logFormat);
    }

    @Override
    public int hashCode() {
        return Objects.hash(index, position, logFormat);
    }

    @Override
    public String toString() {
        return "EntryEnd{index=" + index + ", position=" + position + ", logFormat=" + logFormat + '}';
    }
}
