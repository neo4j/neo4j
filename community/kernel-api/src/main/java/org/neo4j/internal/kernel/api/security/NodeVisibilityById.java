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
package org.neo4j.internal.kernel.api.security;

/**
 * Decides a node's visibility from its id alone, before the node is loaded. An access mode hands one out for a
 * scan when, for every node the scan can return, a single remaining check is decidable from kept per-id state,
 * such as an entity visibility filter's visibility class.
 *
 * <p>Answers reflect committed state only. A cursor must not ask about nodes when its transaction has changes of
 * its own, and must take the normal path when the answer is {@link #UNKNOWN}.
 */
@FunctionalInterface
public interface NodeVisibilityById {
    /** Decide the normal way: load the node and run the traverse check. */
    int UNKNOWN = 0;
    /** The node is visible; no further check is needed. */
    int VISIBLE = 1;
    /** The node is hidden. */
    int HIDDEN = 2;

    /**
     * @param nodeId a node id returned by the scan.
     * @return {@link #VISIBLE}, {@link #HIDDEN} or {@link #UNKNOWN}.
     */
    int decide(long nodeId);
}
