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

import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import org.eclipse.collections.api.IntIterable;
import org.neo4j.storageengine.api.CountsDelta;

public final class CountsDeltaUpdates {

    private CountsDeltaUpdates() {}

    public static void nodeCounts(CountsDelta counts, int[] labels, int delta) {
        counts.incrementNodeCount(ANY_LABEL, delta);
        counts.incrementNodeCount(labels, delta);
    }

    public static void relationshipCounts(
            CountsDelta counts, IntIterable labels, boolean outgoing, boolean loop, int type, int delta) {
        if (outgoing) {
            // ANY, ANY, ANY
            counts.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, delta);
            // ANY, type, ANY
            counts.incrementRelationshipCount(ANY_LABEL, type, ANY_LABEL, delta);
            // N, ANY, ANY
            // N, type, ANY
            labels.each(label -> {
                counts.incrementRelationshipCount(label, ANY_RELATIONSHIP_TYPE, ANY_LABEL, delta);
                counts.incrementRelationshipCount(label, type, ANY_LABEL, delta);
            });
        }
        if (!outgoing || loop) {
            // ANY, ANY, O
            // ANY, type, O
            labels.each(label -> {
                counts.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, label, delta);
                counts.incrementRelationshipCount(ANY_LABEL, type, label, delta);
            });
        }
    }
}
