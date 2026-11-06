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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class RelationshipIdTest {
    @Inject
    private RandomSupport rnd;

    @Test
    void mappedMaxAndMin() {
        var max = RelationshipId.maxMapped();
        assertThat(RelationshipId.isMapped(max)).isTrue();
        assertThat(RelationshipId.isMapped(0L)).isTrue();
    }

    @Test
    void mappedRandom() {
        for (int n = 0; n < 100; n++) {
            var id = rnd.nextLong(RelationshipId.maxMapped());
            assertThat(RelationshipId.isMapped(id)).isTrue();
        }
    }

    @Test
    void encodeAndDecodeMaxAndMinOnAllSchemes() {
        for (var scheme : RelationshipId.schemes) {
            if (scheme == null) {
                continue;
            }
            // Encode and decode max values for each component
            var encoded = scheme.encode(scheme.maxNodeId(), scheme.maxType(), scheme.maxLocalId());
            assertThat(RelationshipId.LocalScheme.decode(encoded)).isEqualTo(scheme);
            assertThat(scheme.localId(encoded)).isEqualTo(scheme.maxLocalId());
            assertThat(scheme.type(encoded)).isEqualTo(scheme.maxType());
            assertThat(scheme.nodeId(encoded)).isEqualTo(scheme.maxNodeId());
            // Encode and decode min values for each component
            encoded = scheme.encode(0, 0, 0);
            assertThat(scheme.localId(encoded)).isEqualTo(0);
            assertThat(scheme.type(encoded)).isEqualTo(0);
            assertThat(scheme.nodeId(encoded)).isEqualTo(0);
        }
    }

    @Test
    void encodeAndDecodeRandomOnAllSchemes() {
        for (var scheme : RelationshipId.schemes) {
            if (scheme == null) {
                continue;
            }
            // Encode and decode random values for each component
            var localId = rnd.nextInt(scheme.maxLocalId());
            var type = rnd.nextInt(scheme.maxType());
            var nodeId = rnd.nextLong(scheme.maxNodeId());
            var encoded = scheme.encode(nodeId, type, localId);
            assertThat(RelationshipId.LocalScheme.decode(encoded)).isEqualTo(scheme);
            assertThat(scheme.localId(encoded)).isEqualTo(localId);
            assertThat(scheme.type(encoded)).isEqualTo(type);
            assertThat(scheme.nodeId(encoded)).isEqualTo(nodeId);
        }
    }

    @Test
    void getSchemeForRangeOfNodesAndTypesAndDirection() {
        // Once for outgoing and another round for incoming
        for (var outgoing = true; outgoing; outgoing = false) {
            var nodeId = 1L << 50;
            var type = 1 << 30;
            RelationshipId.LocalScheme previousScheme = null;
            while (nodeId > 0) {
                while (type > 0) {
                    type = type >>> 1;
                }
                nodeId = nodeId >>> 1;
                var currentScheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
                if (currentScheme != null) {
                    // Make sure we actually fit
                    assertThat(nodeId).isLessThanOrEqualTo(currentScheme.maxNodeId());
                    assertThat(type).isLessThanOrEqualTo(currentScheme.maxType());
                }
                // Whenever we started finding matching schemes we should not have gaps
                assertThat(currentScheme != null || previousScheme == null).isTrue();
                if (previousScheme != null) {
                    // Since node and type are getting smaller we should get more and more local ids but not
                    // necessarily for every shift.
                    assertThat(currentScheme.maxLocalId()).isGreaterThanOrEqualTo(previousScheme.maxLocalId());
                }

                previousScheme = currentScheme;
            }
        }
    }

    @Test
    void toCompactAndFromCompactOnAllSchemes() {
        var schemes = RelationshipId.schemes;
        for (var scheme : schemes) {
            if (scheme == null) {
                continue;
            }
            // Encode a relationshipId with max values for the current scheme
            final var nodeId = scheme.maxNodeId();
            final var type = scheme.maxType();
            final var localId = scheme.maxLocalId();
            final var isOutgoing = scheme.isOutgoing();
            // Encoding this from nodeId in isOutgoing direction for this scheme
            final var expectedRelationshipId = scheme.encode(nodeId, type, localId);
            // Make it compact
            final var compactRelationshipId = RelationshipId.toCompact(expectedRelationshipId);
            // Should be able to go from both nodeId and otherNodeId if we provide the direction and
            // end up with the same relationshipId.
            final var otherNodeId = 1;
            assertThat(RelationshipId.fromCompact(compactRelationshipId, nodeId, otherNodeId, type, isOutgoing))
                    .isEqualTo(expectedRelationshipId);
            assertThat(RelationshipId.fromCompact(compactRelationshipId, otherNodeId, nodeId, type, !isOutgoing))
                    .isEqualTo(expectedRelationshipId);
        }
    }
}
