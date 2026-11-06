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
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.values.storable.Values;

@RandomSupportExtension
class SparseRelationshipsFormatTest {
    @Inject
    private RandomSupport random;

    private static final long NODE_ID = 1_000L;
    private static final long OTHER_NODE_ID = 10_000L;
    private static final int TYPE = 1234;
    private static final ArrayList<StorageProperty> NO_PROPERTIES = new ArrayList<>();

    @ParameterizedTest
    @MethodSource("combinations")
    void shouldWriteAndReadCombinationsOnSameType(List<TestRel> combinations, int expectedSize) {
        var relationships = new ArrayList<Relationship>();
        for (var x : combinations) {
            relationships.add(relationship(NODE_ID)
                    .withType(TYPE)
                    .withProperties(NO_PROPERTIES)
                    .withDirection(x.direction())
                    .withOtherNodeId(x.otherNodeId())
                    .withRelationshipId(x.relationshipId())
                    .build());
        }
        var size = assertReadEqualsWritten(NODE_ID, relationships);
        assertThat(size).isEqualTo(expectedSize);
    }

    record TestRel(RelationshipDirection direction, long otherNodeId, long relationshipId) {}

    private static List<TestRel> perfectSequenceOfLocalIds(RelationshipDirection[] directions, int N) {
        var sequence = new ArrayList<TestRel>();
        var scheme = RelationshipId.LocalScheme.get(NODE_ID, TYPE, true);
        var otherNodeId = OTHER_NODE_ID;
        var localId = 0;
        // Add N relationships of each direction
        for (var direction : directions) {
            // Switch scheme when incoming
            if (direction == INCOMING) {
                scheme = RelationshipId.LocalScheme.get(NODE_ID, TYPE, false);
                localId = 0;
            }
            int n = N;
            while (n-- > 0) {
                var relationshipId = scheme.encode(NODE_ID, TYPE, localId);
                localId++;
                sequence.add(new TestRel(direction, direction == LOOP ? NODE_ID : otherNodeId, relationshipId));
                otherNodeId++;
            }
        }
        return sequence;
    }

    private static Collection<Arguments> combinations() {
        var outScheme = RelationshipId.LocalScheme.get(NODE_ID, TYPE, true);
        var inScheme = RelationshipId.LocalScheme.get(NODE_ID, TYPE, false);

        return Arrays.asList(
                // One outgoing with local id 0
                arguments(List.of(new TestRel(OUTGOING, OTHER_NODE_ID, outScheme.encode(NODE_ID, TYPE, 0))), 9),
                // One incoming with local id 0
                arguments(List.of(new TestRel(INCOMING, OTHER_NODE_ID, inScheme.encode(NODE_ID, TYPE, 0))), 9),
                // One loop with local id 0
                arguments(List.of(new TestRel(LOOP, NODE_ID, inScheme.encode(NODE_ID, TYPE, 0))), 10),
                // Bunch of Outgoing and incoming
                arguments(perfectSequenceOfLocalIds(new RelationshipDirection[] {OUTGOING, INCOMING}, 10), 66),
                // 10 of each of the directions
                arguments(perfectSequenceOfLocalIds(new RelationshipDirection[] {OUTGOING, LOOP, INCOMING}, 10), 99),
                // Out of order local ids
                arguments(
                        List.of(
                                new TestRel(OUTGOING, OTHER_NODE_ID, outScheme.encode(NODE_ID, TYPE, 5)),
                                // Different node, smaller local id
                                new TestRel(OUTGOING, OTHER_NODE_ID + 1, outScheme.encode(NODE_ID, TYPE, 1)),
                                // Same node larger local id
                                new TestRel(OUTGOING, OTHER_NODE_ID + 1, outScheme.encode(NODE_ID, TYPE, 3)),
                                // Different node, local id 0
                                new TestRel(OUTGOING, OTHER_NODE_ID + 2, outScheme.encode(NODE_ID, TYPE, 0))),
                        22),
                // Mapped ids in order and out of order
                arguments(
                        List.of(
                                new TestRel(OUTGOING, OTHER_NODE_ID, 5),
                                // Different node, smaller local id
                                new TestRel(OUTGOING, OTHER_NODE_ID + 1, 1),
                                // Same node larger local id
                                new TestRel(OUTGOING, OTHER_NODE_ID + 1, 3),
                                // Different node, local id 0
                                new TestRel(OUTGOING, OTHER_NODE_ID + 2, 0)),
                        22));
    }

    @Test
    void shouldWriteAndReadSingleRelationshipOfSingleType() {
        // given
        long nodeId = randomNodeId();
        List<Relationship> relationships =
                List.of(relationship(nodeId).withType(random.nextInt(10)).build());

        // when/then
        assertReadEqualsWritten(nodeId, relationships);
    }

    @Test
    void shouldWriteAndReadMultipleRelationshipsOfSingleType() {
        // given
        long nodeId = randomNodeId();
        int type = randomType();
        var relationships = new ArrayList<Relationship>();
        for (int i = 0; i < 3; i++) {
            relationships.add(relationship(nodeId).withType(type).build());
        }

        // when/then
        assertReadEqualsWritten(nodeId, relationships);
    }

    @Test
    void shouldWriteAndReadMultipleRelationshipsOfMultipleTypes() {
        // given
        long nodeId = randomNodeId();
        List<Relationship> relationships = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            relationships.add(relationship(nodeId).withType(random.nextInt(10)).build());
        }

        // when/then
        assertReadEqualsWritten(nodeId, relationships);
    }

    @Test
    void shouldWriteAndReadRelationshipWithLargePropertyData() {
        // given
        long nodeId = randomNodeId();
        var properties = new ArrayList<StorageProperty>();
        for (int i = 0; i < 40; i++) {
            properties.add(new PropertyKeyValue(i, Values.of(random.nextLong())));
        }
        List<Relationship> relationship =
                List.of(relationship(nodeId).withProperties(properties).build());

        // when/then
        assertReadEqualsWritten(nodeId, relationship, 1_000);
    }

    @Test
    void shouldTakeAdvantageOfDeltaCompression() {
        // given
        long nodeId = randomNodeId();
        List<Relationship> relationships = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            relationships.add(relationship(nodeId)
                    .withType(1)
                    .withOtherNodeId(random.nextLong(1_000_000, 1_010_000))
                    .withProperties(emptyProperties())
                    .withRelationshipId(random.nextLong(100_000))
                    .build());
        }

        // when/then
        // TODO the worst-case sparse relationships size calculation is no longer correct
        int empiricallyObservedConservativeMax = 2_000; // i.e. they will usually take < 7B per relationship
        assertReadEqualsWritten(nodeId, relationships, empiricallyObservedConservativeMax);
    }

    private int assertReadEqualsWritten(long nodeId, List<Relationship> relationships, int bufferSize) {
        // Copy to mutable list to be able to sort
        var writtenRelationships = new ArrayList<>(relationships);
        Collections.sort(writtenRelationships);
        var writtenBuffer = write(nodeId, writtenRelationships, bufferSize);
        var size = writtenBuffer.limit();
        var readRelationshps = read(nodeId, writtenBuffer);

        assertThat(writtenRelationships).isEqualTo(readRelationshps);
        return size;
    }

    private int assertReadEqualsWritten(long nodeId, List<Relationship> relationships) {
        return assertReadEqualsWritten(
                nodeId, relationships, relationships.size() * 100 /*common test-worst-case w/ lots of properties?*/);
    }

    private BlockByteBuffer write(long nodeId, List<Relationship> relationships, int bufferSize) {
        var writer = new SparseRelationshipsFormat.Writer();
        BlockByteBuffer targetBuffer = BlockByteBuffer.wrap(new byte[bufferSize]);
        writer.initialize(targetBuffer);
        for (var relationship : relationships) {
            writer.write(
                    relationship.type,
                    relationship.direction(),
                    relationship.otherNodeId,
                    relationship.relationshipId,
                    relationship.getMergedProperties(),
                    relationship.propertiesOffloaded());
        }
        writer.done();
        return targetBuffer.flip();
    }

    private List<Relationship> read(long nodeId, BlockByteBuffer buffer) {
        var rels = new ArrayList<Relationship>();
        SparseRelationshipsFormat.Reader reader = new SparseRelationshipsFormat.Reader();
        reader.initialize(buffer, nodeId, buffer.limit());
        while (reader.nextGroup()) {
            while (reader.nextRelationship()) {
                rels.add(asRelationship(reader, nodeId, buffer));
            }
        }
        return rels;
    }

    private Relationship asRelationship(SparseRelationshipsFormat.Reader reader, long nodeId, BlockByteBuffer buffer) {
        var propertiesBuffer = reader.currentPropertiesBuffer();
        var properties = new ArrayList<StorageProperty>();
        var reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE);
        MutableProperties.visitProperties(propertiesBuffer, (key, buf) -> {
            var value = PropertyValueFormat.read(buf, null, null, null, reusedBigValueBuffer);
            properties.add(new PropertyKeyValue(key, value));
        });
        return Relationship.create(
                reader.currentRelationshipId(),
                nodeId,
                reader.currentOtherNodeId(),
                reader.currentType(),
                reader.currentDirection().matches(Direction.OUTGOING),
                properties);
    }

    private Iterable<StorageProperty> randomProperties() {
        int n = random.nextInt(0, 10);
        var l = new ArrayList<StorageProperty>();
        for (int i = 0; i < n; i++) {
            l.add(new PropertyKeyValue(i, Values.of(random.nextInt())));
        }
        return l;
    }

    private Iterable<StorageProperty> emptyProperties() {
        return new ArrayList<>();
    }

    private long randomRelationshipId() {
        return random.nextLong(BlockLimitations.MAX_MAPPED_RELATIONSHIP_ID);
    }

    private int randomType() {
        return random.nextInt(0x1000000);
    }

    private long randomNodeId() {
        return random.nextBoolean() ? random.nextLong(10) : random.nextLong(BlockLimitations.MAX_NODE_ID);
    }

    private RelationshipBuilder relationship(long nodeId) {
        return new RelationshipBuilder(nodeId);
    }

    private class RelationshipBuilder {
        final long nodeId;
        Long relationshipId;
        Integer type;
        Long otherNodeId;
        Boolean outgoing;
        Iterable<StorageProperty> properties;

        RelationshipBuilder(long nodeId) {
            this.nodeId = nodeId;
        }

        public RelationshipBuilder withDirection(RelationshipDirection direction) {
            this.outgoing = direction != INCOMING;
            return this;
        }

        RelationshipBuilder withType(int type) {
            this.type = type;
            return this;
        }

        RelationshipBuilder withOtherNodeId(long otherNodeId) {
            this.otherNodeId = otherNodeId;
            return this;
        }

        RelationshipBuilder withRelationshipId(long relationshipId) {
            this.relationshipId = relationshipId;
            return this;
        }

        RelationshipBuilder withProperties(Iterable<StorageProperty> properties) {
            this.properties = properties;
            return this;
        }

        Relationship build() {
            long otherNodeId = this.otherNodeId != null ? this.otherNodeId : randomNodeId();
            properties = properties != null ? properties : randomProperties();
            var rel = Relationship.create(
                    relationshipId != null ? relationshipId : randomRelationshipId(),
                    nodeId,
                    otherNodeId,
                    type != null ? type : randomType(),
                    nodeId == otherNodeId | (outgoing != null ? outgoing : random.nextBoolean()),
                    properties);
            var scratch = BlockByteBuffer.allocate(1024);
            GraphUpdates.SerializationContext serializationContext = new GraphUpdates.SerializationContext(
                    BlockCommandReaderFactory.INSTANCE.get(LatestVersions.LATEST_KERNEL_VERSION),
                    null,
                    mock(Stores.class),
                    null,
                    null,
                    null,
                    null,
                    StoreCursors.NULL,
                    CursorContext.NULL_CONTEXT,
                    EmptyMemoryTracker.INSTANCE,
                    null,
                    false,
                    false,
                    null);
            rel.mergeProperties(
                    null,
                    false,
                    scratch,
                    null,
                    false,
                    false,
                    null,
                    serializationContext,
                    NonInlineStorageContext.EMPTY);
            return rel;
        }
    }
}
