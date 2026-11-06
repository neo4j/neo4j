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
package org.neo4j.internal.blockformat.consistency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class GraphDataConsistencyCheckerHasherTest {
    @Inject
    private RandomSupport random;

    private final long highNodeId = 1000;
    private final GraphDataConsistencyChecker.RelationshipIdHashes hashes =
            new GraphDataConsistencyChecker.RelationshipIdHashes(highNodeId, 100);

    @Test
    void noDataShouldMatch() {
        int index = hashes.rangeIndex(0);
        assertThat(hashes.relationshipsHashesMatch(index)).isTrue();
        assertThat(hashes.mappedHashesMatch(index)).isTrue();
    }

    @Test
    void consistentDataShouldMatch() {
        Rel rel = new Rel(0, 1, 10, 7);
        observeRel(rel, RelationshipDirection.OUTGOING);
        observeRel(rel, RelationshipDirection.INCOMING);
        observeMappedRel(rel);

        assertThat(hashes.rangeIndex(rel.source)).isEqualTo(hashes.rangeIndex(rel.target));
        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                .isTrue();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel.source))).isTrue();
    }

    @Test
    void consistentDataShouldMatchWhenShuffled() {
        List<Rel> rels = new ArrayList<>();
        rels.add(new Rel(0, 1, 10, 1));
        rels.add(new Rel(0, 2, 11, 1));
        rels.add(new Rel(1, 2, 12, 2));
        rels.add(new Rel(1, 0, 13, 2));
        rels.add(new Rel(2, 1, 14, 3));
        rels.add(new Rel(0, 1, 15, 3));
        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            observeRel(rel, rel.source < rel.target ? RelationshipDirection.INCOMING : RelationshipDirection.OUTGOING);
        }

        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            observeRel(rel, rel.source < rel.target ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING);
        }

        Collections.shuffle(rels, random.random());
        rels.forEach(this::observeMappedRel);

        for (Rel rel : rels) {
            assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                    .isTrue();
            assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel.source))).isTrue();
        }
    }

    @Test
    void mismatchingDataShouldBeDetected() {
        Rel rel = new Rel(0, 1, 10, 7);
        Rel sameIdDifferentTypeRel = new Rel(0, 1, 10, 8);
        observeRel(rel, RelationshipDirection.OUTGOING);
        observeRel(sameIdDifferentTypeRel, RelationshipDirection.INCOMING);
        observeMappedRel(rel);

        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                .isFalse();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel.source))).isTrue();
    }

    @Test
    void absentDataShouldBeDetected() {
        Rel rel = new Rel(0, 1, 10, 7);
        observeRel(rel, RelationshipDirection.OUTGOING);

        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                .isFalse();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel.source))).isFalse();
    }

    @Test
    void shouldHandleNodesOutsideHighId() {
        Rel rel = new Rel(0, highNodeId + 10, 10, 7);
        observeRel(rel, RelationshipDirection.OUTGOING);
        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                .isFalse();
    }

    @Test
    void shouldSplitManyNodesIntoChunks() {
        Rel rel1 = new Rel(10, 520, 10, 7);
        Rel rel2 = new Rel(200, 300, 20, 7);

        observeRel(rel1, RelationshipDirection.OUTGOING);
        observeRel(rel2, RelationshipDirection.OUTGOING);
        observeRel(rel1, RelationshipDirection.INCOMING);
        observeMappedRel(rel1);

        assertThat(hashes.rangeIndex(rel1.source))
                .isNotEqualTo(rel1.target)
                .isNotEqualTo(rel2.source)
                .isNotEqualTo(rel2.target);

        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel1.source)))
                .isTrue();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel1.source))).isTrue();
        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel1.target)))
                .isTrue();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel1.target))).isTrue();

        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel2.source)))
                .isFalse();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel2.source))).isFalse();
        assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel2.target)))
                .isFalse();
        assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel2.target))).isFalse();
    }

    @Test
    void shouldHandleManyConsistentRelationships() {
        List<Rel> rels = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            rels.add(randomRel(true, i));
        }
        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            var dir = rel.source == rel.target
                    ? RelationshipDirection.LOOP
                    : rel.source < rel.target ? RelationshipDirection.INCOMING : RelationshipDirection.OUTGOING;
            observeRel(rel, dir);
        }

        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            var dir = rel.source == rel.target
                    ? RelationshipDirection.LOOP
                    : rel.source < rel.target ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING;
            if (dir != RelationshipDirection.LOOP) {
                observeRel(rel, dir);
            }
        }

        Collections.shuffle(rels, random.random());
        rels.forEach(this::observeMappedRel);

        for (Rel rel : rels) {
            assertThat(hashes.relationshipsHashesMatch(hashes.rangeIndex(rel.source)))
                    .isTrue();
            assertThat(hashes.mappedHashesMatch(hashes.rangeIndex(rel.source))).isTrue();
        }
    }

    @Test
    void shouldDetectInconsistenciesInManyRelationships() {
        List<Rel> rels = new ArrayList<>();
        int numRels = 1000;
        for (int i = 0; i < numRels; i++) {
            rels.add(randomRel(false, i));
        }
        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            var dir = rel.source == rel.target
                    ? RelationshipDirection.LOOP
                    : rel.source < rel.target ? RelationshipDirection.INCOMING : RelationshipDirection.OUTGOING;
            observeRel(rel, dir);
        }

        Rel mismatching;
        if (random.nextBoolean()) {
            mismatching = rels.remove(random.nextInt(rels.size()));
        } else {
            mismatching = randomRel(false, numRels + 1);
            rels.add(mismatching);
        }

        Collections.shuffle(rels, random.random());
        for (Rel rel : rels) {
            var dir = rel.source == rel.target
                    ? RelationshipDirection.LOOP
                    : rel.source < rel.target ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING;
            if (dir != RelationshipDirection.LOOP) {
                observeRel(rel, dir);
            }
        }

        for (int i = 0; i < hashes.numRanges; i++) {
            boolean inconsistent =
                    i == hashes.rangeIndex(mismatching.source) || i == hashes.rangeIndex(mismatching.target);
            assertThat(hashes.relationshipsHashesMatch(i)).isNotEqualTo(inconsistent);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDetectMismatchingRelationshipIdWithItsRelationshipData(boolean changeNode) {
        // given
        var summary = new ConsistencySummaryStatistics();
        var inconsistencies = new BlockConsistencyChecker.SimpleStatistics.Map(summary);
        var context = mock(BlockConsistencyChecker.Context.class);
        when(context.x1HighId()).thenReturn(highNodeId + 1);
        when(context.inconsistencies()).thenReturn(inconsistencies);
        var checker = new GraphDataConsistencyChecker(context, mebiBytes(8));
        var visitorContext = mock(StoreReader.VisitorContext.class);
        var hashesClient = mock(GraphDataConsistencyChecker.RelationshipIdHashes.RelationshipIdHashesClient.class);
        when(visitorContext.threadLocalResource(any())).thenReturn(hashesClient);
        when(visitorContext.inconsistencies()).thenReturn(inconsistencies);

        // when checking a relationship that doesn't match its actual data
        long sourceNode = random.nextLong(highNodeId);
        long targetNode = random.nextLong(highNodeId);

        var direction = random.nextBoolean() || sourceNode == targetNode
                ? RelationshipDirection.OUTGOING
                : RelationshipDirection.INCOMING;
        long nodeId = direction == RelationshipDirection.OUTGOING ? sourceNode : targetNode;
        long otherNodeId = direction == RelationshipDirection.OUTGOING ? targetNode : sourceNode;
        int type = random.nextInt(100);
        long owningNode = random.nextBoolean() ? nodeId : otherNodeId;
        int localId = random.nextInt(10);

        long relationshipIdOwningNode = changeNode ? owningNode + 1 : owningNode;
        int relationshipIdType = changeNode ? type : type + 1;
        long relationshipId = RelationshipId.LocalScheme.get(
                        relationshipIdOwningNode, relationshipIdType, owningNode == sourceNode)
                .encode(relationshipIdOwningNode, relationshipIdType, localId);
        checker.visitRelationship(
                nodeId,
                relationshipId,
                type,
                otherNodeId,
                direction,
                sourceNode,
                targetNode,
                Collections.emptyList(),
                IntObjectMaps.immutable.empty(),
                visitorContext);

        // then it should detect that inconsistency
        ArgumentCaptor<String> errorStringCaptor = ArgumentCaptor.forClass(String.class);
        verify(context)
                .logError(
                        any(),
                        errorStringCaptor.capture(),
                        eq(BlockConsistencyChecker.EntityType.RELATIONSHIP.withId(relationshipId)),
                        eq(nodeId),
                        eq(type),
                        eq(otherNodeId));
        assertThat(errorStringCaptor.getValue()).contains("has mismatching data w/ its actual data");
    }

    void observeRel(Rel rel, RelationshipDirection seenDirection) {
        try (var client = hashes.newClient()) {
            client.updateRelationshipHashes(rel.id, rel.type, seenDirection, 0, rel.source, rel.target);
        }
    }

    void observeMappedRel(Rel rel) {
        assertThat(RelationshipId.isMapped(rel.id)).isTrue();
        try (GraphDataConsistencyChecker.RelationshipIdHashes.RelationshipIdHashesClient client = hashes.newClient()) {
            client.updateMappedHashes(rel.id, rel.type, rel.source, rel.target);
        }
    }

    Rel randomRel(boolean allowLoop, long id) {
        long source = random.nextLong(highNodeId);
        long target;
        do {
            target = random.nextLong(highNodeId);
        } while (source == target && !allowLoop);
        return new Rel(source, target, id, random.nextInt(100));
    }

    private record Rel(long source, long target, long id, int type) {}
    ;
}
