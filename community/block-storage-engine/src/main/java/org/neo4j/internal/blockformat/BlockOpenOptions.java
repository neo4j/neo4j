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
package org.neo4j.internal.blockformat;

import java.nio.file.OpenOption;
import java.util.List;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.set.ImmutableSet;

/**
 * A place to collect any global open options that all stores should have, like BIG_ENDIAN
 */
public class BlockOpenOptions {

    public static ImmutableSet<OpenOption> DEFAULT_OPEN_OPTIONS = Sets.immutable.empty();

    public static ImmutableSet<OpenOption> buildOpenOptions(OpenOption... openOption) {
        return DEFAULT_OPEN_OPTIONS.newWithAll(List.of(openOption));
    }
}
