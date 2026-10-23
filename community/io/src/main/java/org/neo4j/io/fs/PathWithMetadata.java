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
package org.neo4j.io.fs;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

public record PathWithMetadata(Path path, Optional<Instant> lastModifiedTime, OptionalLong size) {

    public static PathWithMetadata withoutMetadata(Path path) {
        return new PathWithMetadata(path, Optional.empty(), OptionalLong.empty());
    }

    public static PathWithMetadata withMetadata(Path path, Instant lastModifiedTime) {
        return new PathWithMetadata(path, Optional.of(lastModifiedTime), OptionalLong.empty());
    }

    public PathWithMetadata withSize(long size) {
        return new PathWithMetadata(path, lastModifiedTime, OptionalLong.of(size));
    }
}
