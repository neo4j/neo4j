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

import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.graphdb.Direction.BOTH;
import static org.neo4j.internal.blockformat.BlockCommand.Mode;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.MutableRelationships.MAX_SPARSE_RELS_PER_TYPE;
import static org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import static org.neo4j.internal.blockformat.StoreTestUtilities.DEFAULT_INTERNAL_RECORD_SIZES;
import static org.neo4j.internal.schema.IndexPrototype.forSchema;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.impl.list.mutable.primitive.LongArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.DefaultScopedMemoryTracker;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.values.storable.Values;

class MutableRelationshipsTest extends AbstractMutableTest {
    private final DefaultScopedMemoryTracker memoryTracker = new DefaultScopedMemoryTracker(INSTANCE);
    private long mappedRelationshipId;

    @Test
    void createEmpty() {
        // Serialize relationship part of a new empty node
        var relationship = MutableRelationships.create();
        var command = serialize(0L, relationship);

        // Should be a relationship creation command with everything
        // in a new x1 record.
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
        assertNoSparseIndexData(command);
        assertNoDenseTypesInX1(command.nodeId, version, command.x1);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
    }

    @Test
    void createOneSparseRelationship() {
        // Create a single relationship of a type with a low-numbered type,
        // this should fit in the x1 record.
        var mutable = MutableRelationships.create();
        var otherNodeId = otherNodeId();
        var relationshipId = defaultScheme().encode(nodeId, typeId, 1);
        var relationship = Relationship.create(relationshipId, nodeId, otherNodeId, typeId, true, noProps);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        var expectedSparseTypes = new RelTemplate()
                .add(new RelType()
                        .type(typeId)
                        .add(new Rel().other(otherNodeId).relationshipId(relationship.relationshipId)));
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, nodeId, expectedSparseTypes);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(new int[] {typeId});
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
    }

    @Test
    void createOneSparseRelationshipWithMappedId() {
        var mutable = MutableRelationships.create();
        var otherNodeId = otherNodeId();
        var relationshipId = 7L; // This is a mapped id, no scheme in high bits
        var relationship = Relationship.create(relationshipId, nodeId, otherNodeId, typeId, true, noProps);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        var expectedSparseTypes = new RelTemplate()
                .add(new RelType()
                        .type(typeId)
                        .add(new Rel().other(otherNodeId).relationshipId(relationship.relationshipId)));
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, nodeId, expectedSparseTypes);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(new int[] {typeId});
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
        // Needed to register node and type for the allocated mapped id
        assertThat(command.createdSparseIdMaps.toArray()).isEqualTo(new RelationshipsCommand.IdMap[] {
            new RelationshipsCommand.IdMap(relationshipId, otherNodeId, typeId)
        });
        // Should not register on the other end
        var otherMutable = MutableRelationships.create();
        otherMutable.track(relationship);
        command = serialize(otherNodeId, otherMutable);
        assertThat(command.createdSparseIdMaps).isNullOrEmpty();
    }

    @Test
    void createOneSparseRelationshipWithProperties() {
        // Create a single relationship of a type with a low-numbered type,
        // this should fit in the x1 record.
        var mutable = MutableRelationships.create();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(100)));
        props.add(new PropertyKeyValue(7, Values.of(12)));
        var sparse = Relationship.create(1, nodeId, otherNodeId(), typeId, true, props);
        mutable.track(sparse);
        var command = serialize(nodeId, mutable);

        var expectedSparse = new RelTemplate()
                .add(new RelType()
                        .type(typeId)
                        .add(new Rel()
                                .other(sparse.otherNodeId)
                                .relationshipId(sparse.relationshipId)
                                .props(props)));
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, nodeId, expectedSparse);
    }

    @Test
    void createSomeSparseRelationships() {
        var id = 7777L;
        var mutable = MutableRelationships.create();
        var props = new ArrayList<StorageProperty>();
        // Maintain the order that relationships will be read (and written)
        // This is on the edge of what fits in x1
        var expected = new RelTemplate()
                .add(new RelType()
                        .type(3)
                        .add(new Rel().relationshipId(1).other(1001).direction(RelationshipDirection.OUTGOING)))
                .add(new RelType()
                        .type(7)
                        .add(new Rel().relationshipId(3).other(id).direction(RelationshipDirection.LOOP))
                        .add(new Rel().relationshipId(2).other(20).direction(RelationshipDirection.INCOMING)))
                .add(new RelType()
                        .type(1_000_000)
                        .add(new Rel().relationshipId(4).other(7_000_000).direction(RelationshipDirection.OUTGOING))
                        .add(new Rel().relationshipId(7).other(id).direction(RelationshipDirection.LOOP))
                        .add(new Rel().relationshipId(5).other(1_000).direction(RelationshipDirection.INCOMING))
                        .add(new Rel().relationshipId(6).other(1_001).direction(RelationshipDirection.INCOMING)));
        // Track the relationships in reverse order just to be a bit more evil
        for (int i = expected.types.size() - 1; i >= 0; i--) {
            var t = expected.types.get(i);
            for (int j = t.rels.size() - 1; j >= 0; j--) {
                var r = t.rels.get(j);
                var relationship = Relationship.create(
                        r.relationshipId, id, r.otherNodeId, t.type, r.direction.matches(Direction.OUTGOING), props);
                mutable.track(relationship);
            }
        }

        var command = serialize(id, mutable);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, id, expected);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(new int[] {3, 7, 1_000_000});
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
    }

    @Test
    void createManySparseRelationships() {
        // Should expand into xd
        // Maintain the order that relationships will be read (and written)
        // This should overflow into xd
        var expected = new RelTemplate();
        for (int i = 0; i < 50; i++) {
            expected.add(new RelType()
                    .type(i)
                    .add(new Rel().relationshipId(i).other(i + 1000).direction(RelationshipDirection.INCOMING)));
        }
        var id = 7777L;
        var mutable = MutableRelationships.create();
        var props = new ArrayList<StorageProperty>();
        // Track the relationships in reverse order just be a bit more evil
        for (int i = expected.types.size() - 1; i >= 0; i--) {
            var t = expected.types.get(i);
            for (int j = t.rels.size() - 1; j >= 0; j--) {
                var r = t.rels.get(j);
                var relationship = Relationship.create(
                        r.relationshipId,
                        id,
                        r.otherNodeId,
                        t.type,
                        r.direction == RelationshipDirection.OUTGOING,
                        props);
                mutable.track(relationship);
            }
        }

        var command = serialize(id, mutable);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, command.xd, id, expected);
    }

    @Test
    void createSparseWithBigProperty() {
        var mutable = MutableRelationships.create();
        var otherNodeId = otherNodeId();
        var props = listOfSingleBigProperty();
        var relationship = Relationship.create(1, nodeId, otherNodeId, typeId, true, props);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertNBigValueCreations(command, 1);
        assertNBigValueDeletions(command, 0);
        // Construct the expected properties, the big value should be a pointer to the first big value record.
        var expectedSparseTypes = new RelTemplate()
                .add(new RelType()
                        .type(typeId)
                        .add(new Rel()
                                .other(otherNodeId)
                                .relationshipId(relationship.relationshipId)
                                .props(props)));
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, null, nodeId, expectedSparseTypes);

        // Creating the relationship on the other node should NOT cause big value to be created again.
        var otherMutable = MutableRelationships.create();
        otherMutable.track(relationship);
        command = serialize(otherNodeId, otherMutable);
        assertNBigValueCreations(command, 0);
        assertNBigValueDeletions(command, 0);
    }

    @Test
    void createSparseWithIndexMatch() {
        // Create index on type 7, properties 3 and 5 and setup properties to fully
        // match the index.
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(1)));
        props.add(new PropertyKeyValue(3, Values.of(3)));
        props.add(new PropertyKeyValue(4, Values.of(4)));
        props.add(new PropertyKeyValue(5, Values.of(5)));
        props.add(new PropertyKeyValue(7, Values.of(7)));

        var mutable = MutableRelationships.create();
        var otherNodeId = otherNodeId();
        var relationship = Relationship.create(1, nodeId, otherNodeId, 7, true, props);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        var indexData = command.sparseIndexData;
        assertThat(indexData).isNotNull();
        assertThat(indexData.changes.size()).isEqualTo(1);
        // Check relationship that matches the index has the correct index data
        var indexChange = indexData.changes.get(0);
        assertThat(indexChange.index()).isEqualTo(0); // First relationship in list
        assertThat(indexChange.unchangedKeys()).isNullOrEmpty();
        assertThat(indexChange.values()).isNullOrEmpty();

        // Make sure that creating the relationship on the other node does not
        // generate index data.
        var otherMutable = MutableRelationships.create();
        otherMutable.track(relationship);
        command = serialize(otherNodeId, otherMutable);
        indexData = command.sparseIndexData;
        assertThat(indexData).isNull();
    }

    @Test
    void createSparseWithNoIndexMatch() {
        // Create index on type 7, properties 3 and 5 and setup properties to not
        // match the index.
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(1)));
        props.add(new PropertyKeyValue(7, Values.of(7)));

        var mutable = MutableRelationships.create();
        mutable.track(Relationship.create(1, nodeId, otherNodeId(), 7, true, props));
        var command = serialize(nodeId, mutable);

        assertThat(command.sparseIndexData).isNull();
    }

    @Test
    void createDenseRelationships() {
        // Verifies that if many relationships of the same type is created, that
        // type turns dense.
        var mutable = MutableRelationships.create();
        var denseType = new RelType(typeId);
        makeTypeDenseAndCreateRelationships(mutable, denseType, 1);
        var command = serialize(nodeId, mutable);

        // The sparse command is needed to fill in the filter. In this particular case
        // the naming isn't great.
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        // There should be a bloom filter in x1
        assertSparseRelationships(version, command.x1, null, nodeId, null);
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {typeId});
        assertDenseRelationships(command, new RelTemplate().add(denseType));
    }

    @Test
    void createDenseRelationshipsWithProperties() {
        var mutable = MutableRelationships.create();
        // Create so many relationships of the same type so that the node turns dense
        // All relationships will have the same set of properties.
        var denseTypeTemplate = new RelType(typeId);
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(100)));
        props.add(new PropertyKeyValue(7, Values.of(12)));
        makeTypeDenseAndCreateRelationships(mutable, denseTypeTemplate, 1000, props);
        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        // The sparse command is needed to fill in the filter.
        assertThat(command.hasSparseChanges()).isTrue();
        // There should be a bloom filter in x1
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {typeId});
        // We should find the dense relationships
        assertDenseRelationships(command, new RelTemplate().add(denseTypeTemplate));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void createDenseRelationshipsWithIndexMatch(boolean outgoing) {
        // Create index on dense type and set of properties that match it
        createIndexOnType7Properties3And5();
        var matchedProperties = new ArrayList<StorageProperty>();
        matchedProperties.add(new PropertyKeyValue(1, Values.of(1)));
        matchedProperties.add(new PropertyKeyValue(3, Values.of(3)));
        matchedProperties.add(new PropertyKeyValue(5, Values.of(5)));
        // Set of not matching properties
        var notMatchedProperties = new ArrayList<StorageProperty>();
        notMatchedProperties.add(new PropertyKeyValue(1, Values.of(1)));
        notMatchedProperties.add(new PropertyKeyValue(7, Values.of(7)));

        var mutable = MutableRelationships.create();
        // Create so many relationships of the same type so that the node turns dense
        // All relationships will initially have the same set of properties but modify
        // a couple to have the properties that matches index.
        var denseTypeTemplate = relsForTypeTemplate(
                7,
                MAX_SPARSE_RELS_PER_TYPE + 1,
                notMatchedProperties,
                outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING);
        denseTypeTemplate.rels.get(1).props(matchedProperties);
        denseTypeTemplate.rels.get(5).props(matchedProperties);
        createRelationshipsInType(nodeId, mutable, denseTypeTemplate);

        var command = serialize(nodeId, mutable);

        assertThat(command.denseRelationships.size()).isGreaterThan(5);
        for (int i = 0; i < command.denseRelationships.size(); i++) {
            var denseRelationship = command.denseRelationships.get(i);
            if ((i == 1 || i == 5) && outgoing) {
                // Should have index data
                assertThat(denseRelationship.getIndexData()).isNotNull();
            } else {
                assertThat(denseRelationship.getIndexData()).isNull();
            }
        }
    }

    @Test
    void createOneSparseAndDenseRelationships() {
        // One type that has one relationship -> sparse and one type with
        // that many relationships that turns relationships of that type into dense.
        final int denseType = 1;
        final int sparseType = 1000;
        var mutable = MutableRelationships.create();
        int mappedRelationshipId = 1;
        var denseTypeTemplate = new RelType(denseType);
        makeTypeDenseAndCreateRelationships(mutable, denseTypeTemplate, mappedRelationshipId);
        // Use a non-mapped relationship id for the sparse type. It is ok with a mapped here
        // as well but normal case would be a local id.
        var sparseRelationshipId = defaultScheme().encode(nodeId, sparseType, 1);
        var sparse = Relationship.create(sparseRelationshipId, nodeId, otherNodeId(), sparseType, true, noProps);
        mutable.track(sparse);
        var command = serialize(nodeId, mutable);

        var expectedSparse = new RelTemplate()
                .add(new RelType()
                        .type(sparseType)
                        .add(new Rel().other(sparse.otherNodeId).relationshipId(sparse.relationshipId)));
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertSparseRelationships(version, command.x1, command.xd, nodeId, expectedSparse);
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {denseType});
        assertDenseRelationships(command, new RelTemplate().add(denseTypeTemplate));
        // Mode on all dense relationships should be CREATE
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.CREATE);
        }
    }

    @Test
    void createOneSparseAndDenseRelationshipsFalsePositiveOnSparse() {
        // Creates one relationship of type A and so many of type B that B turns
        // dense. Pick A in such a way that the bloom filter "falsly" reports A
        // to be dense. Make sure that A is made dense as well even though it
        // only has one relationship, this is needed for locking to work correctly.
        // Use the bloom filter to find A and B
        int typeB = 18;
        int typeA = getFilterFalsePositiveFor(typeB);

        // Create the sparse and dense relationships
        var mutable = MutableRelationships.create();
        int relationshipId = 1;
        var denseTypeTemplate = new RelType(typeB);
        int delta = makeTypeDenseAndCreateRelationships(mutable, denseTypeTemplate, relationshipId);
        relationshipId += delta;
        var relationship = Relationship.create(relationshipId, nodeId, otherNodeId(), typeA, true, noProps);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        // A bit misleading here but the sparse command contains the bloom filter, should be no
        // relationships in the command.
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        // There should be a bloom filter in x1
        assertHasBloomFilter(command.x1);
        // Mode on all dense relationships should be CREATE
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.CREATE);
        }
    }

    @Test
    void createManyTypesCauseSizeOverflow() {
        // Verifies behavior when many types of relationships are created where
        // each type has just one relationship with one or more properties, the
        // sheer size of the all types should make some types turn dense.
        var mutable = MutableRelationships.create();
        // Create the relationships, one relationship per type with increasing number
        // of properties per type. Start with high value of type to make a type with
        // a low value have many properties, to make sure that moved relationships
        // is by size not default sort order.
        final int highType = 16_000;
        int lowType = highType;
        int estimatedSize = 0;
        int numProps = 1;
        long otherNodeId = otherNodeId();
        long relationshipId = 1;
        int xdMaxSize = commitSerializationBuffers.nodeMaxBuffer().limit();
        while (estimatedSize < xdMaxSize) {
            var props = new ArrayList<StorageProperty>();
            for (int propKey = 0; propKey < numProps; propKey++) {
                props.add(0, new PropertyKeyValue(propKey, Values.of(2)));
                // Note, the buffer is not a valid property, doesn't matter right now.
                // relationship.addProperty( propKey, BlockByteBuffer.allocate(10) );
                estimatedSize += 2;
            }
            var relationship = Relationship.create(relationshipId, nodeId, otherNodeId, lowType, true, props);
            mutable.track(relationship);
            numProps++;
            lowType--;
            relationshipId++;
        }
        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        // There should be a bloom filter in x1
        assertHasBloomFilter(command.x1);
        // Should have at least moved the lowest type that has most properties,
        // most probably some more.
        // Deserialize and check that the sparse high type exists as sparse, not providing
        // a way to retrieve dense relationships.
        // Note that this is not 100% reliable depending on how the bloom filter is setup
        // and the id:s used. It might be that the first relationship is moved due to giving
        // false positive in the bloom filter.
        var rels = readRels(version, command.x1, command.xd, nodeId);
        var found = false;
        for (var t : rels.types) {
            if (t.type == highType) {
                found = true;
                break;
            }
        }
        assertThat(found).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateEmptyCreateRelationship(boolean lenient) {
        var template = new RelTemplate();
        setupRelationships(template);

        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.create(1, nodeId, otherNodeId(), typeId, true, noProps);
        mutable.track(relationship);
        template.add(new RelType(relationship.type)
                .add(new Rel().relationshipId(relationship.relationshipId).other(relationship.otherNodeId)));

        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseCreateRelationshipOfNewType(boolean lenient) {
        final int lowType = 1;
        final int highType = 3;
        int relationshipId = 1;
        var template = new RelTemplate()
                .add(new RelType(lowType)
                        .add(new Rel().relationshipId(relationshipId++).other(otherNodeId())));
        setupRelationships(template);

        // Add a relationship of different type that should be located after the first type
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.create(relationshipId, nodeId, otherNodeId(), highType, true, noProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        template.add(new RelType(relationship.type)
                .add(new Rel().relationshipId(relationship.relationshipId).other(relationship.otherNodeId)));
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(new int[] {highType});
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseAddOneRelationshipOfNewSmallerType(boolean lenient) {
        final int lowType = 1;
        final int highType = 3;
        int relationshipId = 1;
        var template = new RelTemplate()
                .add(new RelType(highType)
                        .add(new Rel().relationshipId(relationshipId++).other(otherNodeId())));
        setupRelationships(template);

        // Add a relationship of different type that should be located after the first type
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.create(relationshipId, nodeId, otherNodeId(), lowType, true, noProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        // Add the new type first
        template.add(
                0,
                new RelType(relationship.type)
                        .add(new Rel()
                                .relationshipId(relationship.relationshipId)
                                .other(relationship.otherNodeId)));
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseDeleteOneAndOnlyRelationship(boolean lenient) {
        // Use local scheme id to be able to verify tombstones
        var scheme = defaultScheme();
        var typeId = 1;
        var relationshipId = scheme.encode(nodeId, typeId, 7);
        var rel = new Rel().relationshipId(relationshipId).other(otherNodeId());
        var type = new RelType(typeId).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.delete(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        mutable.track(relationship);

        final var startTimeOfOldestTx = 0L;
        final var currentTime = startTimeOfOldestTx + 7;
        var command = serializeNoApply(nodeId, mutable, startTimeOfOldestTx, currentTime);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
        // Tombstones contain the local id
        assertThat(readTombstones(version, command.x1, null))
                .isEqualTo(List.of(new Tombstone(currentTime, type.type, scheme.localId(relationshipId))));
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(new int[] {type.type});

        // Check tombstone on other end, should be none
        mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);
        command = serializeNoApply(rel.otherNodeId, mutable, startTimeOfOldestTx, currentTime);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
        // Since scheme is outgoing and this is the incoming end there should be no tombstones.
        assertThat(readTombstones(version, command.x1, null)).isEqualTo(List.of());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseDeleteWithBigProperty(boolean lenient) {
        var bigProperty = new PropertyKeyValue(3, Values.of(new int[1000]));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).prop(bigProperty);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Delete the relationship
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.delete(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertNBigValueCreations(command, 0);
        assertNBigValueDeletions(command, 1);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseWithXdDeleteUntilEmpty(boolean lenient) {
        // Build a template for a node with sufficient number of relationships and some more to make
        // it use and xd record and then store that setup.
        var scheme = defaultScheme();
        var template = templateForXdRelationships(scheme, 0, 10, nodeId, nodeId + 1, nodeId + 10, 10);
        var command = setupRelationships(template);
        var currentX1 = command.x1;
        var expectedTombstones = new ArrayList<Tombstone>();
        final var startTimeOfOldestTx = 1L; // Tombstone time unit
        var commitTime = startTimeOfOldestTx;

        // Delete one relationship at the time until all of them are just tombstones
        for (var type : template.types) {
            for (var rel : type.rels) {
                var mutable = MutableRelationships.update(lenient, false);
                var relationship = rel.delete(nodeId);
                mutable.track(relationship);
                command = serialize(nodeId, mutable, startTimeOfOldestTx, commitTime);
                // Keep track of latest x1, might or might not change depending on new
                // xd is allocated or not.
                currentX1 = command.x1 != null ? command.x1 : currentX1;
                // Add tombstones to list of expectations
                if (!RelationshipId.isMapped(relationship.relationshipId)) {
                    expectedTombstones.add(
                            new Tombstone(commitTime, relationship.type, scheme.localId(relationship.relationshipId)));
                }
                // Fake next commit happening later but still having the oldest transaction alive
                commitTime++;
                assertThat(readTombstones(version, currentX1, command.xd)).isEqualTo(expectedTombstones);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseWithXdDeleteUntilEmptyCleansUpTombstones(boolean lenient) {
        // Build a template for a node with sufficient number of relationships and some more to make
        // it use and xd record and then store that setup.
        var scheme = defaultScheme();
        var template = templateForXdRelationships(scheme, 0, 10, nodeId, nodeId + 1, nodeId + 10, 10);
        var command = setupRelationships(template);
        var currentX1 = command.x1;
        var expectedTombstones = new ArrayList<Tombstone>();
        var startTimeOfOldestTx = 1L; // Tombstone time unit
        var commitTime = startTimeOfOldestTx;

        // Delete one relationship at the time until all of them are just tombstones
        for (var type : template.types) {
            for (var rel : type.rels) {
                var mutable = MutableRelationships.update(lenient, false);
                var relationship = rel.delete(nodeId);
                mutable.track(relationship);
                command = serialize(nodeId, mutable, startTimeOfOldestTx, commitTime);
                // Keep track of latest x1, might or might not change depending on new
                // xd is allocated or not.
                currentX1 = command.x1 != null ? command.x1 : currentX1;
                // Should only leave tombstone for the currently deleted relationship unless
                // it got a mapped id.
                expectedTombstones.clear();
                if (!RelationshipId.isMapped(relationship.relationshipId)) {
                    expectedTombstones.add(
                            new Tombstone(commitTime, relationship.type, scheme.localId(relationship.relationshipId)));
                }
                // Move both oldest transaction and commit time forward a lot to force clean up
                commitTime += 10;
                startTimeOfOldestTx = commitTime;
                assertThat(readTombstones(version, currentX1, command.xd)).isEqualTo(expectedTombstones);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseCleansUpObsoleteTombstones(boolean lenient) {
        // Create a node with two relationships
        var otherNodeId = otherNodeId();
        var typeId = 1;
        var type = new RelType(typeId);
        var localId1 = 1;
        var scheme = defaultScheme();
        var rel1 = new Rel()
                .relationshipId(scheme.encode(nodeId, typeId, localId1))
                .other(otherNodeId);
        type.add(rel1);
        var localId2 = 2;
        var rel2 = new Rel()
                .relationshipId(scheme.encode(nodeId, typeId, localId2))
                .other(otherNodeId);
        type.add(rel2);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        var startTimeOfOldestTx = 6L;
        var currentTime = startTimeOfOldestTx + 1;

        // Delete one of the relationships leaving a tombstone
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.delete(rel1.relationshipId, nodeId, rel1.otherNodeId, type.type, true);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable, startTimeOfOldestTx, currentTime);
        var expectedTombstones = List.of(new Tombstone(currentTime, type.type, localId1));
        assertThat(readTombstones(version, command.x1, null)).isEqualTo(expectedTombstones);

        var relationshipUpdate = Relationship.update(rel2.relationshipId, nodeId, rel2.otherNodeId, type.type, true);
        relationshipUpdate.updateProperties(List.of(new PropertyKeyValue(1, Values.of("x"))), noDeletedProps);

        // Updating the other one with the same oldest tx should keep the tombstone
        // Note that command is not applied
        mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationshipUpdate);
        command = serializeNoApply(nodeId, mutable, startTimeOfOldestTx, currentTime);
        assertThat(readTombstones(version, command.x1, null)).isEqualTo(expectedTombstones);

        // Updating the other with an oldest tx bigger than what the tombstone was
        // written with should remove the tombstone.
        mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationshipUpdate);
        // Emulate that the oldest transaction has died and the current oldest started
        // after that the tombstone was written (at currentTime).
        startTimeOfOldestTx = currentTime + 2;
        // Also move current time further
        currentTime = currentTime + 3;
        command = serializeNoApply(nodeId, mutable, startTimeOfOldestTx, currentTime);
        assertThat(readTombstones(version, command.x1, null)).isEqualTo(List.of());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDropsTombstonesOfTypeMovedToDense(boolean multiVersioned) {
        var scheme = defaultScheme();
        var movedType = new RelType(1);
        for (int localId = 0; localId < 10; localId++) {
            movedType.add(new Rel().other(otherNodeId()).relationshipId(scheme.encode(nodeId, 1, localId)));
        }
        var sparseType = new RelType(2);
        for (int localId = 0; localId < 2; localId++) {
            sparseType.add(new Rel().other(otherNodeId()).relationshipId(scheme.encode(nodeId, 2, localId)));
        }
        setupRelationships(new RelTemplate().add(movedType).add(sparseType));
        var tombstones = tombstones(multiVersioned);

        var deletions = MutableRelationships.update();
        deletions.track(movedType.rels.get(3).delete(nodeId));
        deletions.track(sparseType.rels.get(0).delete(nodeId));
        serialize(nodeId, deletions, tombstones);
        assertThat(recordTombstones(tombstones).toSortedArray())
                .containsExactly(Tombstones.tombstone(1, 3), Tombstones.tombstone(2, 0));

        var creations = MutableRelationships.update();
        for (int localId = 10; localId < 10 + MAX_SPARSE_RELS_PER_TYPE; localId++) {
            creations.track(
                    Relationship.create(scheme.encode(nodeId, 1, localId), nodeId, otherNodeId(), 1, true, noProps));
        }
        serialize(nodeId, creations, tombstones);
        assertThat(denseTypes().mayHaveType(1)).isTrue();
        assertThat(recordTombstones(tombstones).toArray()).containsExactly(Tombstones.tombstone(2, 0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateMovesTypesWithMostTombstonesToDenseWhenTombstonesDoNotFit(boolean multiVersioned) {
        var template = new RelTemplate()
                .add(new RelType(1_000).add(new Rel().other(otherNodeId()).relationshipId(1)));
        setupRelationships(template);
        var mutable = MutableRelationships.update();
        var deleted = trackMoreDeletedInThisBatchThanFit(mutable);

        var tombstones = tombstones(multiVersioned);
        var command = serialize(nodeId, mutable, tombstones);

        assertTypesWithMostTombstonesMovedToDense(deleted, tombstones);
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate());
        assertReadDenseRelationships(template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createMovesTypesWithMostTombstonesToDenseWhenTombstonesDoNotFit(boolean multiVersioned) {
        var mutable = MutableRelationships.create();
        var deleted = trackMoreDeletedInThisBatchThanFit(mutable);

        var tombstones = tombstones(multiVersioned);
        var command = serialize(nodeId, mutable, tombstones);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertTypesWithMostTombstonesMovedToDense(deleted, tombstones);
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate());
        assertReadDenseRelationships(new RelTemplate());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateMovesTypesToDenseWhenTombstonesDoNotFitTheScratchBuffer(boolean multiVersioned) {
        setupRelationships(new RelTemplate()
                .add(new RelType(1).add(new Rel().other(otherNodeId()).relationshipId(1))));
        var mutable = MutableRelationships.update();
        var deleted = trackMoreDeletedInThisBatchThanScratchFits(mutable);

        var tombstones = tombstones(multiVersioned);
        serialize(nodeId, mutable, tombstones);

        assertTombstonesKeptOrDense(deleted, tombstones);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createMovesTypesToDenseWhenTombstonesDoNotFitTheScratchBuffer(boolean multiVersioned) {
        var mutable = MutableRelationships.create();
        var deleted = trackMoreDeletedInThisBatchThanScratchFits(mutable);

        var tombstones = tombstones(multiVersioned);
        var command = serialize(nodeId, mutable, tombstones);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertTombstonesKeptOrDense(deleted, tombstones);
    }

    // Tombstones of types needing four bytes, in timestamp groups far apart, outgrow the relationships they replace
    @Test
    void updateMovesTypeToDenseWhenTombstoneOfDeletedRelationshipDoesNotFit() {
        var tombstones = TimestampTombstonesFormat.forTesting(0L, 0L);
        int evictions = 0;
        for (int smallTombstones = 0; smallTombstones < 16; smallTombstones++) {
            nodeId = 100 + smallTombstones;
            setupRelationships(new RelTemplate());
            var deleted = new LongArrayList();
            long time = 1;
            for (int type = 1; type <= smallTombstones; type++) {
                createAndDelete(type, time, deleted);
            }
            for (int type = 32_768; type < 33_068; type++) {
                time += 40_000;
                if (createAndDelete(type, time, deleted)) {
                    evictions++;
                }
            }
            assertTombstonesKeptOrDense(deleted, tombstones);
        }
        assertThat(evictions).isPositive();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseAddProperty(boolean lenient) {
        var rel = new Rel().relationshipId(1).other(otherNodeId());
        var type = new RelType(1).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        rel.prop(new PropertyKeyValue(3, Values.of("hello")));
        relationship.updateProperties(rel.props, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
        assertThat(command.createdSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
        assertThat(command.deletedSparseOutgoingTypes.toArray()).isEqualTo(EMPTY_INT_ARRAY);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseSmallPropertyToBig(boolean lenient) {
        // Setup relationship with small property
        var smallProperty = new PropertyKeyValue(3, Values.of(123));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).prop(smallProperty);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Update the small property to be big
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);

        var updatedProps = new ArrayList<StorageProperty>();
        updatedProps.add(new PropertyKeyValue(smallProperty.propertyKeyId(), Values.of(new int[1000])));
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertNBigValueCreations(command, 1);
        assertNBigValueDeletions(command, 0);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Patch template
        rel.props(updatedProps);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseBigPropertyToSmall(boolean lenient) {
        // Setup relationship with big property
        var bigProperty = new PropertyKeyValue(3, Values.of(new int[1000]));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).prop(bigProperty);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Update the big property to be small
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var updatedProps = new ArrayList<StorageProperty>();
        var smallValue = new PropertyKeyValue(bigProperty.propertyKeyId(), Values.of(123));
        updatedProps.add(smallValue);
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertNBigValueCreations(command, 0);
        assertNBigValueDeletions(command, 1);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Patch template
        rel.props(updatedProps);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseBigPropertyToAnotherBigProperty(boolean lenient) {
        // Setup relationship with big property
        var bigProperty1 = new PropertyKeyValue(3, Values.of(new int[1000]));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).prop(bigProperty1);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Update the big property to another big property
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var updatedProps = new ArrayList<StorageProperty>();
        var bigProperty2 = new PropertyKeyValue(bigProperty1.propertyKeyId(), Values.of(new int[2000]));
        updatedProps.add(bigProperty2);
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertNBigValueCreations(command, 1);
        assertNBigValueDeletions(command, 1);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Patch template
        rel.props(updatedProps);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseWithMatchingIndex(boolean lenient) {
        // Setup relationships that matches index
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(3, Values.of("before 3")));
        props.add(new PropertyKeyValue(5, Values.of("before 5")));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).props(props);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Update one of the indexed properties but not the other
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var updatedProps = new ArrayList<StorageProperty>();
        updatedProps.add(new PropertyKeyValue(5, Values.of("after 5")));
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        var indexData = command.sparseIndexData;
        assertThat(indexData).isNotNull();
        assertThat(indexData.changes).isNotNull();
        assertThat(indexData.changes.size()).isEqualTo(1);
        var change = indexData.changes.get(0);
        assertThat(change.unchangedKeys()).isEqualTo(new int[] {3});
        var beforeProperties = readProperties(BlockByteBuffer.wrap(change.values()));
        assertThat(beforeProperties).hasSize(1);
        assertThat(beforeProperties.get(0).value().equals("before 5")).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseWithNoMatchingIndex(boolean lenient) {
        // Setup relationships that matches index
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(3, Values.of(3)));
        props.add(new PropertyKeyValue(5, Values.of(5)));
        var rel = new Rel().other(otherNodeId()).relationshipId(1).props(props);
        var type = new RelType(7).add(rel);
        var template = new RelTemplate().add(type);
        setupRelationships(template);

        // Add another property that is not matching the index, should not trigger any update
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var updatedProps = new ArrayList<StorageProperty>();
        updatedProps.add(new PropertyKeyValue(10, Values.of(10)));
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        var indexData = command.sparseIndexData;
        assertThat(indexData).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseAddNewTypesBeforeAndAfter(boolean lenient) {
        var initialType = new RelType(1000).add(new Rel().other(otherNodeId()));
        var template = new RelTemplate().add(initialType);
        setupRelationships(template);

        // Add type with lower value
        var mutable = MutableRelationships.update(lenient, false);
        var lowestType = new RelType(1).add(new Rel().other(otherNodeId()));
        template.types.add(0, lowestType);
        mutable.track(lowestType.rels.get(0).create(nodeId));
        var command = serialize(nodeId, mutable);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertSparseRelationships(version, command.x1, null, nodeId, template);

        // Add type with higher value
        mutable = MutableRelationships.update(lenient, false);
        var highestType = new RelType(2000).add(new Rel().other(otherNodeId()));
        template.types.add(highestType);
        mutable.track(highestType.rels.get(0).create(nodeId));
        command = serialize(nodeId, mutable);
        assertSparseRelationships(version, command.x1, null, nodeId, template);

        // Add a type inbetween the initial and the lowest
        mutable = MutableRelationships.update(lenient, false);
        var secondLowestType = new RelType(500).add(new Rel().other(otherNodeId()));
        template.types.add(1, secondLowestType);
        mutable.track(secondLowestType.rels.get(0).create(nodeId));
        command = serialize(nodeId, mutable);
        assertSparseRelationships(version, command.x1, null, nodeId, template);

        // Add a type inbetween the initial and the highest
        mutable = MutableRelationships.update(lenient, false);
        var secondHighestType = new RelType(1500).add(new Rel().other(otherNodeId()));
        template.types.add(3, secondHighestType);
        mutable.track(secondHighestType.rels.get(0).create(nodeId));
        command = serialize(nodeId, mutable);
        assertSparseRelationships(version, command.x1, null, nodeId, template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDense(boolean lenient) {
        // Update sparse node in steps until it turns dense. Should group from X1
        // into different XD sizes until it turns dense and then delete the XD record.
        var denseType = new RelType(1_234).add(new Rel().other(otherNodeId()));
        var template = new RelTemplate().add(denseType);
        setupRelationships(template);

        var turnedDense = false;
        DynamicRecord previousXd = null;
        while (!turnedDense) {
            var rel = new Rel().other(otherNodeId());
            denseType.add(rel);
            var mutable = MutableRelationships.update(lenient, false);
            mutable.track(rel.create(nodeId));
            var command = serialize(nodeId, mutable);
            if (command.denseEdge) {
                turnedDense = true;
                assertHasBloomFilter(command.x1);
                assertThat(command.xd).isNull();
                assertThat(previousXd.id).isEqualTo(command.deletedXdId);
                assertThat(previousXd.idSize).isEqualTo(command.deletedXdSize);
            } else if (command.xd != null) {
                if (previousXd == null) {
                    // First xd, should be small size
                    assertThat(command.xd.idSize).isEqualTo(1);
                } else {
                    // Xd should either stay same size or increase
                    assertThat(command.xd.idSize).isGreaterThanOrEqualTo(previousXd.idSize);
                    // Possible to grow, but should delete previous if not growing
                    if (command.xd.id != previousXd.id) {
                        assertThat(command.deletedXdId).isEqualTo(previousXd.id);
                        assertThat(command.deletedXdSize).isEqualTo(previousXd.idSize);
                    }
                }
            } else {
                assertThat(previousXd).isNull();
            }
            previousXd = command.xd;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateTinySparseAndDenseWithTombstone(boolean lenient) {
        // Make a node that has one type that is dense and one tiny sparse
        // relationship that is deleted to make it a tombstone. This should
        // force the bloom filter and tombstone to co exist in x1.
        final var denseType = 777;
        var denseTypeTemplate = denseTypeTemplate(denseType, noProps);
        int sparseType = getFilterTrueNegativeFor(denseType);
        final var scheme = defaultScheme();
        final var idOfInitialSparseRelationship = scheme.encode(nodeId, sparseType, 1);
        var initialSparseRelationship = new Rel().other(otherNodeId()).relationshipId(idOfInitialSparseRelationship);
        var sparseTypeTemplate = new RelType().type(sparseType).add(initialSparseRelationship);
        var template = new RelTemplate().add(denseTypeTemplate).add(sparseTypeTemplate);
        var command = setupRelationships(template);
        assertThat(command.isDenseEdge()).isTrue();

        // Delete the sparse relationship. This tests that a single small tombstone fits together
        // with a dense filter and can be read correctly.
        var mutable = MutableRelationships.update(lenient, false);
        var modification = MutableRelationships.Relationship.delete(
                idOfInitialSparseRelationship, nodeId, initialSparseRelationship.otherNodeId, sparseType, true);
        mutable.track(modification);
        final long startTimeOfOldestTx = 0L + 1L;
        final long currentTime = startTimeOfOldestTx + 1L;
        command = serialize(nodeId, mutable, startTimeOfOldestTx, currentTime);
        // Should be a tombstone in x1
        assertThat(readTombstones(version, command.x1, null))
                .isEqualTo(
                        List.of(new Tombstone(currentTime, sparseType, scheme.localId(idOfInitialSparseRelationship))));
        // Should only be x1
        assertThat(command.xd()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseBigToEmpty(boolean lenient) {
        // Create a node with many relationships but still not dense, should use XD.
        // Gradually shrink this into no relationships at all.
        var typeWithMany = relsForTypeTemplate(412, MAX_SPARSE_RELS_PER_TYPE / 2, noProps);
        var template = new RelTemplate().add(typeWithMany);
        var command = setupRelationships(template);
        var previousXd = command.xd;
        assertThat(previousXd).isNotNull();
        while (!typeWithMany.rels.isEmpty()) {
            var rel = typeWithMany.rels.remove(0);
            var mutable = MutableRelationships.update(lenient, false);
            mutable.track(rel.delete(nodeId));
            command = serialize(nodeId, mutable);
            if (command.xd != null) {
                assertThat(previousXd).isNotNull();
                // Xd should stay same size or decrease
                assertThat(command.xd.idSize).isLessThanOrEqualTo(previousXd.idSize);
                // Shrinking should delete the tail
                assertThat(command.xd.id).isEqualTo(previousXd.id);
            } else {
                if (previousXd != null) {
                    assertThat(command.deletedXdId).isEqualTo(previousXd.id);
                    assertThat(command.deletedXdSize).isEqualTo(previousXd.idSize);
                }
            }
            previousXd = command.xd;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseAddProperty(boolean lenient) {
        // Adds a new property to an existing relationship of a type that is dense.
        var template = templateForDenseRelationships(7, noProps);
        setupRelationships(template);

        // Update one of the dense relationships
        var type = template.types.get(0);
        var rel = type.rels.get(1); // Not the first one to make it a bit more challenging
        var mutable = MutableRelationships.update(lenient, false);
        var relationship = Relationship.update(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var props = new ArrayList<StorageProperty>();
        props.add(0, new PropertyKeyValue(1, Values.of(2)));
        relationship.updateProperties(props, noDeletedProps);
        rel.props(props);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isFalse();
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.denseRelationships.size()).isEqualTo(1);
        var changed = command.denseRelationships.get(0);
        assertProperties(BlockByteBuffer.wrap(changed.data), props);
        assertReadDenseRelationships(template);
        assertThat(changed.mode).isEqualTo(Mode.UPDATE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseUpdateProperty(boolean lenient) {
        // Updates a property on an existing relationship of a type that is dense.
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(100)));
        props.add(new PropertyKeyValue(7, Values.of(12)));
        var template = templateForDenseRelationships(3, props);
        setupRelationships(template);
        var mutable = MutableRelationships.update(lenient, false);

        // Update property on one of the relationships
        var denseTypeTemplate = template.types.get(0);
        var rel = denseTypeTemplate.rels.get(10); // Not the first one
        // Build the property change set, updating the second property
        rel.cloneProps();
        var prop = rel.props.remove(1);
        prop = new PropertyKeyValue(prop.propertyKeyId(), Values.of("hello"));
        rel.props.add(1, prop);
        var updatedProps = new ArrayList<StorageProperty>();
        updatedProps.add(prop);
        var relationship = rel.get(nodeId);
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isFalse();
        assertReadDenseRelationships(template);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        var changed = command.denseRelationships.get(0);
        assertThat(changed.mode).isEqualTo(Mode.UPDATE);
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void updateDenseUpdateWithMatchingIndex(boolean lenient, boolean outgoing) {
        // Updates a property on an existing relationship of a type that is dense.
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(3, Values.of("before 3")));
        props.add(new PropertyKeyValue(5, Values.of("before 5")));
        var template = new RelTemplate()
                .add(relsForTypeTemplate(
                        7,
                        MAX_SPARSE_RELS_PER_TYPE + 1,
                        props,
                        outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING));
        setupRelationships(template);
        var mutable = MutableRelationships.update(lenient, false);

        // Update index matching property on one of the relationships
        var denseTypeTemplate = template.types.get(0);
        var rel = denseTypeTemplate.rels.get(10); // Not the first one
        // Build the property change set, updating the second property
        rel.cloneProps();
        var prop = rel.props.remove(1);
        prop = new PropertyKeyValue(prop.propertyKeyId(), Values.of("after 5"));
        rel.props.add(1, prop);
        var updatedProps = new ArrayList<StorageProperty>();
        updatedProps.add(prop);
        var relationship = rel.get(nodeId);
        relationship.updateProperties(updatedProps, noDeletedProps);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isFalse();
        assertReadDenseRelationships(template);
        assertThat(command.denseRelationships.size()).isEqualTo(1);
        var relUpdate = command.denseRelationships.get(0);
        var indexData = relUpdate.getIndexData();
        if (outgoing) {
            assertThat(indexData).isNotNull();
            assertThat(indexData.unchangedKeys()).isEqualTo(new int[] {3});
            var indexProperties = readProperties(BlockByteBuffer.wrap(indexData.beforeValues()));
            assertThat(indexProperties).hasSize(1);
            assertThat(indexProperties.get(0).value().equals("before 5")).isTrue();
        } else {
            assertThat(indexData).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseAddDenseRelationship(boolean lenient) {
        int denseType = 111;
        var template = templateForDenseRelationships(denseType, noProps);
        setupRelationships(template);

        // Add a new relationship of the dense type
        var denseTypeTemplate = template.types.get(0);
        var rel = new Rel().other(otherNodeId()).outgoing(false);
        denseTypeTemplate.add(rel);
        var relationship = rel.create(nodeId);
        var mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isFalse();
        assertThat(command.denseEdge).isFalse();
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.denseRelationships.size()).isEqualTo(1);
        var changed = command.denseRelationships.get(0);
        assertThat(changed.data).isNotNull();
        assertThat(changed.mode).isEqualTo(Mode.CREATE);
        assertReadDenseRelationships(template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseDeleteDenseRelationship(boolean lenient) {
        var template = templateForDenseRelationships(111, noProps);
        setupRelationships(template);

        // Remove a relationship from the dense type
        var type = template.types.get(0);
        var rel = type.rels.get(1); // Not the first one to make it a bit more challenging
        var relationship = Relationship.delete(rel.relationshipId, nodeId, rel.otherNodeId, type.type, true);
        var mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);
        type.rels.remove(1);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isFalse();
        assertThat(command.denseEdge).isFalse();
        // There should be the dense command with one relationship with both before and after value
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.denseRelationships.size()).isEqualTo(1);
        var changed = command.denseRelationships.get(0);
        assertThat(changed.mode).isEqualTo(Mode.DELETE);
        assertReadDenseRelationships(template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseAddSparseRelationship(boolean lenient) {
        var template = templateForDenseRelationships(111, noProps);
        setupRelationships(template);

        var denseType = template.types.get(0);
        // Add a new relationship of a type that doesn't match the dense type filter
        final var sparseRel = new Rel().relationshipId(1).other(otherNodeId());
        final var sparseType =
                new RelType().type(getFilterTrueNegativeFor(denseType.type)).add(sparseRel);
        var relationship = Relationship.create(
                sparseRel.relationshipId,
                nodeId,
                sparseRel.otherNodeId,
                sparseType.type,
                sparseRel.outgoing(),
                sparseRel.props);
        var mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isTrue();
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Filter in x1 and sparse rel in xd. X1 is updated with pointer to xd.
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate().add(sparseType));
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {denseType.type});
        assertThat(command.hasDenseChanges()).isFalse();
        assertReadDenseRelationships(template);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateDenseAddAnotherSparseRelationship(boolean lenient) {
        var denseType = denseTypeTemplate(111, noProps);
        var template = new RelTemplate().add(denseType);
        final var sparseRel1 = new Rel().relationshipId(1).other(otherNodeId());
        final var sparseType =
                new RelType().type(getFilterTrueNegativeFor(denseType.type)).add(sparseRel1);
        template.add(sparseType);
        var initialCommand = setupRelationships(template);

        // Add another relationship of the sparse type
        final var sparseRel2 = new Rel().relationshipId(2).other(otherNodeId());
        sparseType.add(sparseRel2);
        var relationship = Relationship.create(
                sparseRel2.relationshipId,
                nodeId,
                sparseRel2.otherNodeId,
                sparseType.type,
                sparseRel2.outgoing(),
                sparseRel2.props);
        var mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        // X1 might or might not be updated depending on if XD pointer changes
        var x1 = command.x1 != null ? command.x1 : initialCommand.x1;
        assertSparseRelationships(version, x1, command.xd, nodeId, new RelTemplate().add(sparseType));
        assertDenseTypesInX1(command.nodeId, version, x1, new int[] {denseType.type});
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.hasDenseChanges()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateBothX1AndXdOnNewVersionAndXdChange(boolean lenient) {
        var denseType = denseTypeTemplate(111, noProps);
        var template = new RelTemplate().add(denseType);
        final var sparseRel1 = new Rel().relationshipId(1).other(otherNodeId());
        final var sparseType =
                new RelType().type(getFilterTrueNegativeFor(denseType.type)).add(sparseRel1);
        template.add(sparseType);
        setupRelationships(template);

        // Add another relationship of the sparse type
        final var sparseRel2 = new Rel().relationshipId(2).other(otherNodeId());
        sparseType.add(sparseRel2);
        var relationship = Relationship.create(
                sparseRel2.relationshipId,
                nodeId,
                sparseRel2.otherNodeId,
                sparseType.type,
                sparseRel2.outgoing(),
                sparseRel2.props);
        var mutable = MutableRelationships.update(lenient, false);
        mutable.track(relationship);
        var command = serializeFutureVersion(nodeId, mutable);

        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate().add(sparseType));
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {denseType.type});
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.hasDenseChanges()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateBothX1AndXdOnNewVersionAndX1Change(boolean lenient) {
        var denseType = denseTypeTemplate(111, noProps);
        var template = new RelTemplate().add(denseType);
        final var sparseRel1 = new Rel().relationshipId(1).other(otherNodeId());
        final var sparseType =
                new RelType().type(getFilterTrueNegativeFor(denseType.type)).add(sparseRel1);
        template.add(sparseType);
        setupRelationships(template);

        var newDenseType = new RelType(typeId);
        var mutable = MutableRelationships.update(lenient, false);
        makeTypeDenseAndCreateRelationships(mutable, newDenseType, 1000);
        var command = serializeFutureVersion(nodeId, mutable);

        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate().add(sparseType));
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {denseType.type, newDenseType.type});
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        assertThat(command.hasDenseChanges()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDenseNewDenseType(boolean lenient) {
        // Setup simple sparse node with one relationship
        var sparseType = new RelType(1001).add(new Rel().relationshipId(1).other(otherNodeId()));
        var template = new RelTemplate().add(sparseType);
        setupRelationships(template);

        // Add another type that will force the node to become dense
        var mutable = MutableRelationships.update(lenient, false);
        var denseType = denseTypeTemplate(getFilterTrueNegativeFor(sparseType.type), noProps);
        createAndTrackRelsOfType(nodeId, denseType, mutable);

        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // X1 is updated with filter and pointer to XD. XD is created.
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertThat(command.hasSparseChanges()).isTrue();
        assertThat(command.hasDenseChanges()).isTrue();
        assertThat(command.denseEdge).isTrue();
        assertSparseRelationships(version, command.x1, command.xd, nodeId, new RelTemplate().add(sparseType));
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {denseType.type});
        assertReadDenseRelationships(new RelTemplate().add(denseType));
        assertThat(command.denseRelationships.size()).isGreaterThan(1);
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.CREATE);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDenseSameType(boolean lenient) {
        // Setup simple sparse node with one relationship
        var originalSparseRel = new Rel().relationshipId(mappedRelationshipId++).other(otherNodeId());
        var theType = new RelType(1001).add(originalSparseRel);
        var template = new RelTemplate().add(theType);
        setupRelationships(template);

        // Add a bunch of more relationships to the same type to make it move to dense
        var mutable = MutableRelationships.update(lenient, false);
        var additionals = denseTypeTemplate(theType.type, noProps);
        createAndTrackRelsOfType(nodeId, additionals, mutable);

        var command = serialize(nodeId, mutable);

        assertThat(command.hasSparseChanges()).isTrue();
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // X1 is updated with filter, no need for XD
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNull();
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {theType.type});
        assertThat(command.denseEdge).isTrue();
        // Add the original sparse relationship first
        additionals.rels.add(0, originalSparseRel);
        assertReadDenseRelationships(new RelTemplate().add(additionals));
        // Even though that some of the moved sparse relationships is not new they should be
        // flagged with CREATE mode
        assertThat(command.denseRelationships.size()).isGreaterThan(1);
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.CREATE);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDenseManyTypes(boolean lenient) {
        // Setup a bunch of sparse types with one or two relationships each
        var types = new RelType[] {
            new RelType(1).add(new Rel().relationshipId(1).other(otherNodeId())),
            new RelType(2)
                    .add(new Rel().relationshipId(1).other(otherNodeId()))
                    .add(new Rel().relationshipId(2).other(otherNodeId())),
            new RelType(3).add(new Rel().relationshipId(1).other(otherNodeId())),
            new RelType(4)
                    .add(new Rel().relationshipId(1).other(otherNodeId()))
                    .add(new Rel().relationshipId(2).other(otherNodeId())),
        };
        var template = new RelTemplate().add(types);
        setupRelationships(template);

        // Make each of the types dense by adding a lot more relationships to the type
        var mutable = MutableRelationships.update(lenient, false);
        for (var t : types) {
            var additionals = denseTypeTemplate(t.type, noProps);
            createAndTrackRelsOfType(nodeId, additionals, mutable);
            // Add the additional relationships to the template
            t.rels.addAll(additionals.rels);
        }

        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // X1 is updated with filter, no need for XD
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNull();
        assertSparseRelationships(version, command.x1, null, nodeId, new RelTemplate());
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {1, 2, 3, 4});
        assertReadDenseRelationships(template);
        // Turned dense
        assertThat(command.denseEdge).isTrue();
        // Even though that some of the moved sparse relationships is not new they should be
        // flagged with CREATE mode
        assertThat(command.denseRelationships.size()).isGreaterThan(1);
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.CREATE);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDenseInSteps(boolean lenient) {
        // Create node without any relationships
        var template = new RelTemplate();
        setupRelationships(template);

        var typeTemplate = new RelType(1001);
        template.add(typeTemplate);
        long relationshipId = 1;

        byte[] lastx1 = null;

        // Add relationships until we filled x1 and started using xd
        while (true) {
            var rel = new Rel()
                    .relationshipId(relationshipId++)
                    .other(otherNodeId())
                    .direction(RelationshipDirection.INCOMING);
            typeTemplate.add(rel);
            var relationship = rel.create(nodeId);
            var mutable = MutableRelationships.update(lenient, false);
            mutable.track(relationship);

            var command = serialize(nodeId, mutable);

            assertSparseRelationships(version, command.x1, command.xd, nodeId, template);
            lastx1 = command.x1 != null ? command.x1 : lastx1;
            if (command.xd != null) {
                // No more room in x1
                break;
            }
        }

        // Add more to make the node dense
        while (true) {
            var rel = new Rel()
                    .relationshipId(relationshipId++)
                    .other(otherNodeId())
                    .direction(RelationshipDirection.INCOMING);
            typeTemplate.add(rel);
            var relationship = rel.create(nodeId);
            var mutable = MutableRelationships.update(lenient, false);
            mutable.track(relationship);

            var command = serialize(nodeId, mutable);

            if (command.xd == null) {
                assertReadDenseRelationships(template);
                break;
            }
            // X1 might or might not be updated depense on if XD pointer changes
            lastx1 = command.x1 != null ? command.x1 : lastx1;
            assertSparseRelationships(version, lastx1, command.xd, nodeId, template);
        }

        // Continue adding a bit more to the now dense node
        int n = 100;
        while (n-- > 0) {
            var rel = new Rel()
                    .relationshipId(relationshipId++)
                    .other(otherNodeId())
                    .direction(RelationshipDirection.INCOMING);
            typeTemplate.add(rel);
            var relationship = rel.create(nodeId);
            var mutable = MutableRelationships.update(lenient, false);
            mutable.track(relationship);

            var command = serialize(nodeId, mutable);

            assertThat(command.hasSparseChanges()).isFalse();
            assertReadDenseRelationships(template);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateSparseToDenseDueToOverflow(boolean lenient) {
        // Setup a node with 3 types without false positives in bloom filter.
        // The second type should be the one that overflows and should cause that type to be moved.
        // This test is very sensitive to changes in XD size!
        final int sparse1 = 1;
        final int dense = getFilterTrueNegativeFor(sparse1); // Assumes increased values of types
        final int sparse2 = getFilterTrueNegativeFor(dense);
        var props = new ArrayList<StorageProperty>();
        final int numProps = 10;
        for (int propKey = 0; propKey < numProps; propKey++) {
            props.add(new PropertyKeyValue(propKey, Values.of(2)));
        }
        final int numRels = 10;
        var nextRelationshipId = new MutableLong();
        var template = new RelTemplate()
                .add(addNRelationships(new RelType(sparse1), numRels, props, nextRelationshipId))
                .add(addNRelationships(new RelType(dense), numRels, props, nextRelationshipId))
                .add(addNRelationships(new RelType(sparse2), numRels, props, nextRelationshipId));
        var setupCommand = setupRelationships(template);
        // assertHasNoDenseRelationshipCommand();
        assertSparseRelationships(version, setupCommand.x1, setupCommand.xd, nodeId, template);
        assertDenseTypesInX1(setupCommand.nodeId, version, setupCommand.x1, new int[] {});

        // Grow the middle type a lot by adding a lot of relationships so that type becomes
        // dense but still not too many so that it gets dense by reaching limit on number
        // of relationships before getting dense, it should overflow in size.
        var mutable = MutableRelationships.update(lenient, false);
        int numMore = MAX_SPARSE_RELS_PER_TYPE - 1 - numRels;
        while (numMore-- > 0) {
            var relationship = Relationship.create(
                    nextRelationshipId.getAndIncrement(), nodeId, otherNodeId(), dense, false, props);
            mutable.track(relationship);
        }

        var command = serialize(nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Turned dense
        assertThat(command.denseEdge).isTrue();
        // Remove the type that is expected to be dense from the template.
        template.types.remove(1);
        assertSparseRelationships(version, command.x1, command.xd, nodeId, template);
        assertDenseTypesInX1(command.nodeId, version, command.x1, new int[] {dense});
        // TODO: assert dense
    }

    @Test
    void deleteEmpty() {
        setupRelationships(new RelTemplate());

        var mutable = MutableRelationships.delete();
        var command = serialize(nodeId, mutable);

        // Should be a relationship deletion command
        assertThat(command.mode).isEqualTo(Mode.DELETE);
        assertThat(command.hasSparseChanges()).isTrue();
        assertThat(command.hasDenseChanges()).isFalse();
    }

    @Test
    void deleteBigSparse() {
        // Delete a sparse node that uses xd.
        // First create the node
        var template = templateForXd();
        var createCommand = setupRelationships(template);
        assertThat(createCommand.xd).isNotNull();

        // Now delete it. To avoid constraint violation, delete all
        // relations in the template.
        var mutable = MutableRelationships.delete();
        for (var t : template.types) {
            for (var r : t.rels) {
                mutable.track(r.delete(createCommand.nodeId));
            }
        }
        var command = serialize(createCommand.nodeId, mutable);

        assertThat(command.mode).isEqualTo(Mode.DELETE);
        assertThat(command.deletedXdId).isEqualTo(createCommand.xd.id);
        assertThat(command.deletedXdSize).isEqualTo(createCommand.xd.idSize);
        assertThat(command.hasSparseChanges()).isTrue();
        assertThat(command.hasDenseChanges()).isFalse();
    }

    RelTemplate templateForXd() {
        var template = new RelTemplate();
        for (int i = 0; i < 50; i++) {
            template.add(new RelType()
                    .type(i)
                    .add(new Rel().relationshipId(i).other(i + 1000).direction(RelationshipDirection.INCOMING)));
        }
        return template;
    }

    @Test
    void deleteWithDeletedSparseRelationship() {
        // Create a node with a relationship
        var rel = new Rel().relationshipId(1).other(otherNodeId());
        setupRelationships(new RelTemplate().add(new RelType().add(rel)));

        // Delete the relationship and the node, this should be accepted
        var mutable = MutableRelationships.delete();
        var relationship = rel.delete(nodeId);
        mutable.track(relationship);

        // Should fail on constraint violation
        serialize(nodeId, mutable);
        assertThat(constraintViolationException).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteWithDeletedSparseRelationshipWithBigProperty(boolean lenient) {
        // Create a node with a relationship that has a big property
        var otherNodeId = otherNodeId();
        var rel = new Rel().relationshipId(1).other(otherNodeId).bigProp(1);
        var template = new RelTemplate().add(new RelType().type(typeId).add(rel));
        setupRelationships(template);

        // Delete the relationship and the node, this should be accepted
        var mutable = MutableRelationships.delete();
        var relationship = rel.delete(nodeId);
        mutable.track(relationship);

        var command = serialize(nodeId, mutable);
        assertNBigValueCreations(command, 0);
        assertNBigValueDeletions(command, 1);

        var otherMutable = MutableRelationships.update(lenient, false);
        otherMutable.track(relationship); // Should be same instance
        otherMutable.deleted(); // Not strictly necessary

        command = serialize(otherNodeId, otherMutable);
        assertNBigValueCreations(command, 0);
        assertNBigValueDeletions(command, 0);
    }

    @Test
    void deleteWithDeletedSparseRelationshipMatchingIndex() {
        // Setup node with relationship with properties matching index
        createIndexOnType7Properties3And5();
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(1)));
        props.add(new PropertyKeyValue(3, Values.of(3)));
        props.add(new PropertyKeyValue(5, Values.of(5)));
        var otherNodeId = otherNodeId();
        var rel = new Rel().relationshipId(1).other(otherNodeId).props(props);
        var template = new RelTemplate().add(new RelType().type(7).add(rel));
        setupRelationships(template);

        // Delete and serialize the relationship
        var mutable = MutableRelationships.delete();
        var relationship = rel.delete(nodeId);
        mutable.track(relationship);
        var command = serialize(nodeId, mutable);

        var indexData = command.sparseIndexData;
        assertThat(indexData).isNotNull();
        assertThat(indexData.changes).isNullOrEmpty();
        assertThat(indexData.deletes).isNotNull();
        assertThat(indexData.deletes.size()).isEqualTo(1);
        var deleted = indexData.deletes.get(0);
        assertThat(deleted.type() == relationship.type
                        && deleted.otherNodeId() == relationship.otherNodeId
                        && deleted.compactRelationshipId() == RelationshipId.toCompact(relationship.relationshipId))
                .isTrue();
        // TODO: Assert that property 3 and 5 are present with correct values
        var previousValuesBuffer = deleted.values();
        assertThat(previousValuesBuffer).isNotNull();
    }

    @Test
    void deleteWithDeletedDenseRelationships() {
        final int type = 7;
        var template = templateForDenseRelationships(type, new ArrayList<>());
        var denseRels = template.types.get(0).rels;
        int numberOfRels = denseRels.size();
        setupRelationships(template);

        var mutable = MutableRelationships.delete();
        // Delete all dense relationships and track them as deleted
        for (var r : denseRels) {
            var relationship = r.delete(nodeId);
            mutable.track(relationship);
        }

        var command = serialize(nodeId, mutable);

        assertThat(constraintViolationException).isNull();
        assertThat(command.denseRelationships.size()).isEqualTo(numberOfRels);
        assertThat(command.mode).isEqualTo(Mode.DELETE);
        assertThat(command.denseEdge).isTrue();
        for (var denseRel : command.denseRelationships) {
            assertThat(denseRel.mode).isEqualTo(Mode.DELETE);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteWithDeletedDenseRelationshipsWithBigProperty(boolean lenient) {
        var denseType = denseTypeTemplate(7, listOfSingleBigProperty());
        var template = new RelTemplate().add(denseType);
        var denseRels = denseType.rels;
        int numberOfDenseRels = denseRels.size();
        setupRelationships(template);

        var mutable = MutableRelationships.delete();
        // Delete all dense relationships and track them as deleted
        // Also track the deletion in the other end for second part of the test
        TreeMap<Long, MutableRelationships> otherNodes = new TreeMap<>();
        for (var r : denseRels) {
            var relationship = r.delete(nodeId);
            mutable.track(relationship);
            // Assumes each relationships connects to a new other node
            var otherMutable = MutableRelationships.update(lenient, false);
            otherNodes.put(r.otherNodeId, otherMutable);
            otherMutable.track(relationship);
        }

        var command = serialize(nodeId, mutable);

        assertThat(constraintViolationException).isNull();
        assertNBigValueCreations(command, 0);
        // The big value should not be deleted until the other node has generated its command
        // Tha last one should generate the delete.
        // assertNBigValueDeletions( 0 );
        assertThat(command.denseRelationships.size()).isEqualTo(numberOfDenseRels);
        assertThat(command.mode).isEqualTo(Mode.DELETE);

        // Now delete all the other nodes. When done all big properties should be gone
        // TODO: Clean up this test
        // int numBigValueDeletes = 0;
        for (var otherNodeId : otherNodes.keySet()) {
            var otherMutable = otherNodes.get(otherNodeId);
            otherMutable.deleted(); // Not strictly necessary
            serialize(otherNodeId, otherMutable);
            // numBigValueDeletes += bigValueDeletions.size();
        }
        // assertThat( numBigValueDeletes ).isEqualTo( numberOfDenseRels );
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void deleteWithDeletedDenseRelationshipsMatchingIndex(boolean outgoing) {
        // Create index on dense type and set of properties that match it
        createIndexOnType7Properties3And5();
        var matchedProperties = new ArrayList<StorageProperty>();
        matchedProperties.add(new PropertyKeyValue(1, Values.of(1)));
        matchedProperties.add(new PropertyKeyValue(3, Values.of(3)));
        matchedProperties.add(new PropertyKeyValue(5, Values.of(5)));
        // Set of not matching properties
        var notMatchedProperties = new ArrayList<StorageProperty>();
        notMatchedProperties.add(new PropertyKeyValue(1, Values.of(1)));
        notMatchedProperties.add(new PropertyKeyValue(7, Values.of(7)));

        var denseTypeTemplate = relsForTypeTemplate(
                7,
                MAX_SPARSE_RELS_PER_TYPE + 1,
                notMatchedProperties,
                outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING);
        var matching1 = denseTypeTemplate.rels.get(1);
        matching1.props(matchedProperties);
        var matching2 = denseTypeTemplate.rels.get(5);
        matching2.props(matchedProperties);
        var template = new RelTemplate().add(denseTypeTemplate);
        setupRelationships(template);

        // Delete all the dense relationships
        var mutable = MutableRelationships.delete();
        for (var rel : denseTypeTemplate.rels) {
            var relationship = rel.delete(nodeId);
            mutable.track(relationship);
        }

        var command = serialize(nodeId, mutable);

        assertThat(command.denseRelationships.size()).isGreaterThan(5);
        for (int i = 0; i < command.denseRelationships.size(); i++) {
            var deleted = command.denseRelationships.get(i);
            var indexData = deleted.getIndexData();
            assertThat(deleted.mode).isEqualTo(Mode.DELETE);
            if ((i == 1 || i == 5) && outgoing) {
                assertThat(indexData).isNotNull();
                var indexProperties = readProperties(BlockByteBuffer.wrap(indexData.beforeValues()));
                assertThat(indexProperties).hasSize(2);
                assertThat(indexProperties.get(0).value().equals(3)).isTrue();
                assertThat(indexProperties.get(1).value().equals(5)).isTrue();
            } else {
                assertThat(indexData).isNull();
            }
        }
    }

    @Test
    void deleteWithDeletedDenseAndSparseRelationships() {
        final var denseType = denseTypeTemplate(7, new ArrayList<>());
        final var sparseRel = new Rel().relationshipId(1).other(otherNodeId());
        final var sparseType =
                new RelType().type(getFilterTrueNegativeFor(denseType.type)).add(sparseRel);

        var template = new RelTemplate().add(denseType).add(sparseType);
        var denseRels = template.types.get(0).rels;
        int numberOfDenseRels = denseRels.size();
        setupRelationships(template);

        // Delete the sparse and all the dense relationships
        var mutable = MutableRelationships.delete();
        var sparseRelationship = sparseRel.delete(nodeId);
        mutable.track(sparseRelationship);
        for (var rel : denseRels) {
            var relationship = rel.delete(nodeId);
            mutable.track(relationship);
        }

        var command = serialize(nodeId, mutable);

        assertThat(constraintViolationException).isNull();
        assertThat(command.denseRelationships.size()).isEqualTo(numberOfDenseRels);
        assertThat(command.mode).isEqualTo(Mode.DELETE);
    }

    @Test
    void tryDeleteWithExistingSparseRelationship() {
        // Should throw exception when trying to delete when there exists relationships.
        setupRelationships(new RelTemplate().add(new RelType().type(typeId).add(new Rel().other(otherNodeId()))));
        var mutable = MutableRelationships.delete();

        // Sets the constraint violation exception if it happened
        serializeNoApply(nodeId, mutable);
        assertThat(constraintViolationException).isNotNull();
    }

    @Test
    void tryDeleteWithTwoExistingSparseRelationshipOneDeleted() {
        var rel1 = new Rel().other(otherNodeId());
        var rel2 = new Rel().other(otherNodeId());
        setupRelationships(new RelTemplate().add(new RelType(typeId).add(rel1)).add(new RelType(typeId + 1).add(rel2)));

        // Should throw exception when trying to delete when there exists relationships.
        var mutable = MutableRelationships.delete();
        var relationship1 = rel1.delete(nodeId);
        mutable.track(relationship1);
        mutable.deleted();
        // Sets the constraint violation exception if it happened
        serializeNoApply(nodeId, mutable);
        assertThat(constraintViolationException).isNotNull();
    }

    @Test
    void tryDeleteWithDenseRelationships() {
        var denseType = denseTypeTemplate(7, new ArrayList<>());
        setupRelationships(new RelTemplate().add(denseType));

        var mutable = MutableRelationships.delete();

        // Delete all but one dense relationships
        int i = 0;
        for (var rel : denseType.rels) {
            if (i != 7) {
                var relationship = rel.delete(nodeId);
                mutable.track(relationship);
            }
            i++;
        }
        // Sets the constraint violation exception if it happened
        serializeNoApply(nodeId, mutable);
        assertThat(constraintViolationException).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldSetIndexDataForCreatedRelationshipWhenOtherUpdatedBeforeForSameTypeSparse(boolean lenient) {
        // given
        int keyId = 3;
        int otherKeyId = keyId + 1;
        createIndex(typeId, keyId);
        var existingRelationship = new Rel().other(1).prop(new PropertyKeyValue(keyId, Values.intValue(101)));
        setupRelationships(new RelTemplate().add(new RelType(typeId).add(existingRelationship)));

        // when
        var update = MutableRelationships.update(lenient, false);
        var updatedRelationship = existingRelationship.get(nodeId);
        updatedRelationship.updateProperties(
                List.of(new PropertyKeyValue(otherKeyId, Values.intValue(505))), IntLists.immutable.empty());
        update.track(updatedRelationship);
        var createdRelationship = new Rel().other(2).prop(new PropertyKeyValue(keyId, Values.intValue(102)));
        createdRelationship.type = typeId;
        update.track(createdRelationship.create(nodeId));
        var command = serialize(nodeId, update);

        // then
        assertThat(command.sparseIndexData.changes.size()).isOne();
        var indexUpdate = command.sparseIndexData.changes.iterator().next();
        // index 0: the updated relationship (because it has lower otherNodeId), index 1: the created relationship
        assertThat(indexUpdate.index()).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldSetIndexDataForCreatedRelationshipWhenOtherUpdatedBeforeForSameTypeDense(boolean lenient) {
        // given
        int keyId = 3;
        int otherKeyId = keyId + 1;
        createIndex(typeId, keyId);
        var existingRelationships = denseTypeTemplate(
                typeId, new ArrayList<>(List.of(new PropertyKeyValue(keyId, Values.stringValue("abc")))));
        setupRelationships(new RelTemplate().add(existingRelationships));

        // when
        var update = MutableRelationships.update(lenient, false);
        var updatedRelationship = existingRelationships.rels.get(0).get(nodeId);
        updatedRelationship.updateProperties(
                List.of(new PropertyKeyValue(otherKeyId, Values.intValue(505))), IntLists.immutable.empty());
        update.track(updatedRelationship);
        var createdRelationship =
                new Rel().other(otherNodeId()).prop(new PropertyKeyValue(keyId, Values.intValue(102)));
        createdRelationship.type = typeId;
        update.track(createdRelationship.create(nodeId));
        var command = serialize(nodeId, update);

        // then
        assertThat(command.denseRelationships.size()).isEqualTo(2);
        assertThat(command.denseRelationships.get(0).mode).isEqualTo(Mode.UPDATE);
        var createdDenseRelationship = command.denseRelationships.get(1);
        assertThat(createdDenseRelationship.mode).isEqualTo(Mode.CREATE);
        assertThat(createdDenseRelationship.getIndexData()).isNotNull();
    }

    @ParameterizedTest
    @MethodSource("propertyAndRelationshipCountPermutations")
    void shouldHandleIdempotentRemovePropertyLenient(int numOtherProperties, int numOtherRelationships) {
        // given
        var initialProperties = listOfProperties(numOtherProperties, 2);
        var initialRelationships = relsForTypeTemplate(typeId, numOtherRelationships, new ArrayList<>());
        var relationship = relationship(initialProperties);
        initialRelationships.add(relationship);
        setupRelationships(new RelTemplate().add(initialRelationships));

        // when
        var update = MutableRelationships.update(true, false);
        int nonExistentKey = random.nextInt(numOtherProperties) * 2 + 1;
        var updatedRelationship = relationship.get(nodeId);
        updatedRelationship.updateProperties(emptyList(), IntLists.immutable.of(nonExistentKey));
        update.track(updatedRelationship);
        var command = serialize(nodeId, update);

        // then
        assertThat(command.hugeEntityProperties).isNull();
        relationshipCursor.init(
                nodeId,
                RelationshipSelection.selection(updatedRelationship.type, Direction.OUTGOING),
                updatedRelationship.otherNodeId,
                updatedRelationship.relationshipId,
                false);
        assertThat(relationshipCursor.next()).isTrue();
        assertThat(readProperties(relationshipCursor)).isEqualTo(initialProperties);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldUpdateBigValueRecordsOnSmallerNodeInSingleSidedMode(boolean updatingSide) {
        // given
        nodeId = updatingSide ? 0 : 10;
        int propertyKeyId = 1;
        List<StorageProperty> initialProperties =
                List.of(new PropertyKeyValue(propertyKeyId, random.nextAlphaNumericTextValue(200, 200)));
        var initialRelationships = relsForTypeTemplate(
                typeId,
                1,
                initialProperties,
                updatingSide ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING);
        var relationship = initialRelationships.rels.get(0);
        setupRelationships(new RelTemplate().add(initialRelationships));
        assertThat(nodeId < relationship.otherNodeId).isEqualTo(updatingSide);

        // when
        var update = MutableRelationships.update(true, true);
        var updatedRelationship = relationship.get(nodeId);
        updatedRelationship.updateProperties(emptyList(), IntLists.immutable.of(propertyKeyId));
        update.track(updatedRelationship);
        var command = serialize(nodeId, update);

        // then
        if (updatingSide) {
            assertThat(command.deletedBigValueRecords.size()).isEqualTo(1);
        } else {
            assertThat(command.deletedBigValueRecords).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldOnlyUpdateHugeEntityPropertiesOnSmallerNodeInSingleSidedMode(boolean updatingSide) {
        // given
        nodeId = updatingSide ? 0 : 10;
        var initialProperties = listOfProperties(1_000);
        var initialRelationships = relsForTypeTemplate(
                typeId,
                1,
                initialProperties,
                updatingSide ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING);
        var relationship = initialRelationships.rels.get(0);
        setupRelationships(new RelTemplate().add(initialRelationships));
        assertThat(nodeId < relationship.otherNodeId).isEqualTo(updatingSide);

        // when
        var update = MutableRelationships.update(true, true);
        var updatedRelationship = relationship.get(nodeId);
        updatedRelationship.updateProperties(
                emptyList(), IntLists.immutable.of(initialProperties.get(0).propertyKeyId()));
        update.track(updatedRelationship);
        var command = serialize(nodeId, update);

        // then
        if (updatingSide) {
            assertThat(command.hugeEntityProperties.size()).isEqualTo(1);
        } else {
            assertThat(command.hugeEntityProperties).isNull();
        }
    }

    @Test
    void shouldMemoryTrackDenseRelationships() {
        // given
        setupRelationships(new RelTemplate());

        // when
        var mutableRelationships = MutableRelationships.update();
        for (int i = 0; i < 500; i++) {
            mutableRelationships.track(Relationship.create(i, nodeId, nodeId, 1, true, Collections.emptyList()));
        }
        long heapBeforeSerialize = memoryTracker.estimatedHeapMemory();
        serialize(nodeId, mutableRelationships);
        long heapAfterSerialize = memoryTracker.estimatedHeapMemory();

        // then the relationships for this type turned dense and should therefor inflate the heap memory a bit,
        // one DenseRelationship instance per dense relationship. If these would remain in XD then only
        // ~1k should be allocated for that buffer.
        assertThat(heapAfterSerialize - heapBeforeSerialize).isGreaterThan(10_000);
    }

    private static Stream<Arguments> propertyAndRelationshipCountPermutations() {
        List<Arguments> list = new ArrayList<>();
        for (int numOtherProperties : new int[] {1, 64, 8192}) {
            for (int numOtherRelationships : new int[] {0, 1_000}) {
                list.add(Arguments.of(numOtherProperties, numOtherRelationships));
            }
        }
        return list.stream();
    }

    private int makeTypeDenseAndCreateRelationships(
            MutableRelationships mutable, RelType type, int mappedRelationshipIdStart) {
        return makeTypeDenseAndCreateRelationships(mutable, type, mappedRelationshipIdStart, new ArrayList<>());
    }

    // Returns number of relationships created
    // Next internal id to use is relationshipIdStart + returned number of relationships created.
    private int makeTypeDenseAndCreateRelationships(
            MutableRelationships mutable,
            RelType type,
            int mappedRelationshipIdStart,
            ArrayList<StorageProperty> properties) {
        int delta = 0;
        for (int i = 0; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
            var rel = new Rel()
                    .relationshipId(mappedRelationshipIdStart++)
                    .other(otherNodeId())
                    .props(properties);
            type.add(rel);
            var relationship = rel.create(nodeId);
            mutable.track(relationship);
            delta++;
        }
        return delta;
    }

    private void createRelationshipsInType(long nodeId, MutableRelationships mutable, RelType type) {
        for (var rel : type.rels) {
            mutable.track(rel.create(nodeId));
        }
    }

    // Makes the specified type dense by adding relationships to the needed number of other nodes.
    private RelTemplate templateForDenseRelationships(int type, ArrayList<StorageProperty> properties) {
        return new RelTemplate().add(denseTypeTemplate(type, properties));
    }

    private RelType denseTypeTemplate(int type, ArrayList<StorageProperty> properties) {
        return relsForTypeTemplate(type, MAX_SPARSE_RELS_PER_TYPE + 1, properties);
    }

    private RelTemplate templateForXdRelationships(
            RelationshipId.LocalScheme scheme,
            int startType,
            int endType,
            long nodeId,
            long startNode,
            long endNode,
            int numExtraInXd) {
        int currentType = startType;
        var template = new RelTemplate();
        var otherNode = startNode;
        var hasXd = false;
        var localId = 0;
        while (!hasXd && numExtraInXd > 0) {
            // Add another relationship to the current type
            var type = template.getType(currentType);
            if (type == null) {
                type = new RelType(currentType);
                template.add(type);
            }
            // We could keep track of localId per type here to avoid running out of
            // those but this makes it a bit more exciting.
            var relationshipId = localId <= scheme.maxLocalId()
                    ? scheme.encode(nodeId, type.type, localId++)
                    : mappedRelationshipId++;
            var rel = new Rel().other(otherNode).relationshipId(relationshipId);
            type.add(rel);

            // Build a command for the requested node from the current template
            var mutable = MutableRelationships.create();
            for (var t : template.types) {
                for (var r : t.rels) {
                    mutable.track(r.create(nodeId));
                }
            }
            var command = serializeNoApply(nodeId, mutable);
            hasXd = command.xd != null;
            if (hasXd) {
                numExtraInXd--;
            }
            // Next type
            currentType++;
            if (currentType > endType) {
                currentType = startType;
            }
            // Next other node
            otherNode++;
            if (otherNode > endNode) {
                otherNode = startNode;
            }
            // We should not turn dense when requesting xd
            assert !command.hasDenseChanges();
        }
        return template;
    }

    private RelType relsForTypeTemplate(int type, int n, List<StorageProperty> properties) {
        return relsForTypeTemplate(type, n, properties, RelationshipDirection.OUTGOING);
    }

    private RelType relsForTypeTemplate(
            int type, int n, List<StorageProperty> properties, RelationshipDirection direction) {
        var t = new RelType().type(type);
        for (int i = 0; i < n + 1; i++) {
            t.add(relationship(properties, direction));
        }
        return t;
    }

    private Rel relationship(List<StorageProperty> properties) {
        return relationship(properties, RelationshipDirection.OUTGOING);
    }

    private Rel relationship(List<StorageProperty> properties, RelationshipDirection direction) {
        return new Rel()
                .relationshipId(mappedRelationshipId++)
                .other(otherNodeId())
                .direction(direction)
                .props(properties);
    }

    private final int typeId = 1;

    private int getFilterFalsePositiveFor(int typeB) {
        int typeA = 0;
        for (; typeA < 1_000_000; typeA++) {
            var filter = RelationshipTypeBloomFilter.empty(
                    DEFAULT_INTERNAL_RECORD_SIZES.relationshipTypeBloomFilterNumLongs);
            filter.add(typeB);
            if (typeA != typeB && filter.mayHaveType(typeA)) {
                return typeA;
            }
        }
        throw new RuntimeException("Could not find false positive");
    }

    static int getFilterTrueNegativeFor(int type) {
        var filter =
                RelationshipTypeBloomFilter.empty(DEFAULT_INTERNAL_RECORD_SIZES.relationshipTypeBloomFilterNumLongs);
        filter.add(type);
        return getFilterTrueNegativeFor(type, filter);
    }

    private static int getFilterTrueNegativeFor(int type, RelationshipTypeBloomFilter filter) {
        for (int trueNegative = type + 1; trueNegative < 1_000_000_000; trueNegative++) {
            if (!filter.mayHaveType(trueNegative)) {
                return trueNegative;
            }
        }
        throw new RuntimeException("Could not find true negative");
    }

    private void assertSparseRelationships(
            BlockFormatVersion version, byte[] x1, DynamicRecord xd, long nodeId, RelTemplate expectedSparse) {
        // x1 header
        var x1Record = X1Record.fromData(nodeId, version, x1, xd);
        var reader = NodeRelsFormat.reader(DEFAULT_INTERNAL_RECORD_SIZES);
        reader.initialize(x1Record, xd);

        var actualSparse = readSparseRels(reader, nodeId);
        expectedSparse = expectedSparse == null ? new RelTemplate() : expectedSparse;
        assertThat(actualSparse).isEqualTo(expectedSparse);
    }

    // Returns whether the deletion moved a type to dense, which only tombstones can cause
    private boolean createAndDelete(int type, long time, MutableLongList deleted) {
        long relationshipId = RelationshipId.LocalScheme.get(nodeId, type, true).encode(nodeId, type, 0);
        var creation = MutableRelationships.update();
        creation.track(Relationship.create(relationshipId, nodeId, firstOtherNodeId, type, true, noProps));
        serialize(nodeId, creation, 0, time);
        var denseTypes = denseTypes();
        if (Tombstones.isDense(denseTypes, type)) {
            return false;
        }
        var deletion = MutableRelationships.update();
        deletion.track(Relationship.delete(relationshipId, nodeId, firstOtherNodeId, type, true));
        serialize(nodeId, deletion, 0, time);
        deleted.add(Tombstones.tombstone(type, 0));
        return !Objects.equals(denseTypes, denseTypes());
    }

    private static Tombstones tombstones(boolean multiVersioned) {
        if (!multiVersioned) {
            return TimestampTombstonesFormat.forTesting(0L, 1L);
        }
        var tombstones = new TransactionTombstonesFormat();
        tombstones.beginTransaction(1, () -> 0);
        return tombstones;
    }

    // Three types full of ids and 800 types of one id each
    private LongList trackMoreDeletedInThisBatchThanFit(MutableRelationships mutable) {
        var scheme = defaultScheme();
        var deleted = new LongArrayList();
        for (int type = 1; type <= 803; type++) {
            int maxLocalId = type <= 3 ? RelationshipId.MAX_LOCAL_ID : 0;
            for (int localId = 0; localId <= maxLocalId; localId++) {
                mutable.trackDeletedInThisBatch(scheme.encode(nodeId, type, localId));
                deleted.add(Tombstones.tombstone(type, localId));
            }
        }
        return deleted;
    }

    // Types of one id each, more than the scratch buffer holds
    private LongList trackMoreDeletedInThisBatchThanScratchFits(MutableRelationships mutable) {
        var deleted = new LongArrayList();
        for (int type = 2; type < 3_500; type++) {
            mutable.trackDeletedInThisBatch(
                    RelationshipId.LocalScheme.get(nodeId, type, true).encode(nodeId, type, 0));
            deleted.add(Tombstones.tombstone(type, 0));
        }
        return deleted;
    }

    private void assertTypesWithMostTombstonesMovedToDense(LongList deleted, Tombstones tombstones) {
        var denseTypes = denseTypes();
        for (int type = 1; type <= 3; type++) {
            assertThat(denseTypes.mayHaveType(type)).isTrue();
        }
        assertThat(recordTombstones(tombstones).isEmpty()).isFalse();
        assertTombstonesKeptOrDense(deleted, tombstones);
    }

    // A tombstone may only be dropped when its type is dense, the relationship id cache considers those full
    private void assertTombstonesKeptOrDense(LongList deleted, Tombstones tombstones) {
        var denseTypes = denseTypes();
        var kept = recordTombstones(tombstones).toSet();
        deleted.forEach(tombstone -> assertThat(
                        kept.contains(tombstone) || Tombstones.isDense(denseTypes, Tombstones.type(tombstone)))
                .isTrue());
        kept.forEach(tombstone -> assertThat(Tombstones.isDense(denseTypes, Tombstones.type(tombstone)))
                .isFalse());
    }

    private NodeRelsFormat.Reader storedRecordReader() {
        var x1 = stores.x1Store.relationships.newRecord();
        assertThat(stores.x1Store.relationships.read(storeCursors, x1, nodeId)).isTrue();
        var reader = NodeRelsFormat.reader(stores.recordSizes);
        reader.initialize(x1);
        reader.ensureXdLoaded(stores.dynamicRelationshipStore, storeCursors, INSTANCE);
        return reader;
    }

    private RelationshipTypeBloomFilter denseTypes() {
        return storedRecordReader().getDenseTypesFilter();
    }

    private LongList recordTombstones(Tombstones tombstones) {
        var buffer = storedRecordReader().getTombstonesBuffer();
        return buffer == null
                ? LongLists.immutable.empty()
                : tombstones.reserving(buffer, LongLists.immutable.empty(), null);
    }

    private record Tombstone(long timestamp, int type, long id) {}

    private List<Tombstone> readTombstones(BlockFormatVersion version, byte[] x1, DynamicRecord xd) {
        var x1Record = X1Record.fromData(nodeId, version, x1, xd);
        var recordReader = NodeRelsFormat.reader(DEFAULT_INTERNAL_RECORD_SIZES);
        recordReader.initialize(x1Record, xd);
        var tombstones = new ArrayList<Tombstone>();
        var buffer = recordReader.getTombstonesBuffer();
        if (buffer == null) {
            return tombstones;
        }
        var tombstonesReader = TimestampTombstonesFormat.forTesting(0L, 0L).newReader();
        tombstonesReader.initialize(buffer);
        while (tombstonesReader.next()) {
            tombstones.add(new Tombstone(tombstonesReader.timestamp, tombstonesReader.type, tombstonesReader.localId));
        }
        return tombstones;
    }

    private void assertNoDenseTypesInX1(long nodeId, BlockFormatVersion version, byte[] x1) {
        var x1Record = X1Record.fromData(nodeId, version, x1, null);
        var reader = NodeRelsFormat.reader(DEFAULT_INTERNAL_RECORD_SIZES);
        reader.initialize(x1Record, null);
        assertThat(reader.getDenseTypesFilter()).isNull();
    }

    private void assertDenseTypesInX1(long nodeId, BlockFormatVersion version, byte[] x1, int[] expectedDenseTypes) {
        // Check the dense types by checking the filter
        var x1Record = X1Record.fromData(nodeId, version, x1, null);
        var reader = NodeRelsFormat.reader(DEFAULT_INTERNAL_RECORD_SIZES);
        reader.initialize(x1Record, null);
        var denseTypesFilter = reader.getDenseTypesFilter();
        if (denseTypesFilter != null) {
            for (var t : expectedDenseTypes) {
                assertThat(denseTypesFilter.mayHaveType(t)).isTrue();
            }
        } else {
            assertThat(expectedDenseTypes == null || expectedDenseTypes.length == 0)
                    .isTrue();
        }
    }

    private RelationshipsCommand serialize(long nodeId, MutableRelationships mutation) {
        var command = serializeNoApply(nodeId, mutation);
        apply(List.of(command));
        return command;
    }

    private RelationshipsCommand serializeFutureVersion(long nodeId, MutableRelationships mutation) {
        var command = serializeNoApplyFutureVersion(nodeId, mutation);
        apply(List.of(command));
        return command;
    }

    private RelationshipsCommand serialize(
            long nodeId, MutableRelationships mutation, long startTimeOfOldestTx, long currentTimestamp) {
        var command = serializeNoApply(nodeId, mutation, startTimeOfOldestTx, currentTimestamp);
        apply(List.of(command));
        return command;
    }

    private RelationshipsCommand serializeNoApply(long nodeId, MutableRelationships mutation) {
        return serializeNoApply(nodeId, mutation, 0L, 0L);
    }

    private RelationshipsCommand serializeNoApplyFutureVersion(long nodeId, MutableRelationships mutation) {
        return serializeNoApply(
                nodeId, mutation, 0L, 0L, KernelVersion.GLORIOUS_FUTURE, BlockFormatVersion.GLORIOUS_FUTURE);
    }

    private RelationshipsCommand serializeNoApply(
            long nodeId, MutableRelationships mutation, long startTimeOfOldestTx, long currentTimestamp) {
        return serializeNoApply(
                nodeId, mutation, startTimeOfOldestTx, currentTimestamp, logMetadataProvider.kernelVersion(), version);
    }

    private RelationshipsCommand serialize(long nodeId, MutableRelationships mutation, Tombstones tombstones) {
        var command = serializeNoApply(nodeId, mutation, tombstones, logMetadataProvider.kernelVersion(), version);
        apply(List.of(command));
        return command;
    }

    private RelationshipsCommand serializeNoApply(
            long nodeId,
            MutableRelationships mutation,
            long startTimeOfOldestTx,
            long currentTimestamp,
            KernelVersion kernelVersion,
            BlockFormatVersion version) {
        return serializeNoApply(
                nodeId,
                mutation,
                TimestampTombstonesFormat.forTesting(startTimeOfOldestTx, currentTimestamp),
                kernelVersion,
                version);
    }

    private RelationshipsCommand serializeNoApply(
            long nodeId,
            MutableRelationships mutation,
            Tombstones tombstones,
            KernelVersion kernelVersion,
            BlockFormatVersion version) {
        try {
            constraintViolationException = null;
            return mutation.serialize(
                    nodeId,
                    GraphUpdates.serializationContext(
                            BlockCommandReaderFactory.INSTANCE.get(kernelVersion),
                            version,
                            stores,
                            tombstones,
                            commitSerializationBuffers,
                            storeCursors,
                            cursorContext,
                            memoryTracker,
                            idSequenceProvider,
                            false));
        } catch (ConstraintViolationTransactionFailureException e) {
            constraintViolationException = e;
            return null;
        }
    }

    private RelationshipsCommand setupRelationships(RelTemplate template) {
        TreeMap<Long, MutableRelationships> nodes = new TreeMap<>();
        var root = MutableRelationships.create();
        nodes.put(nodeId, root);
        for (var t : template.types) {
            for (var r : t.rels) {
                var rel = Relationship.create(r.relationshipId, nodeId, r.otherNodeId, t.type, r.outgoing(), r.props);
                root.track(rel);
                var other = nodes.computeIfAbsent(rel.otherNodeId, k -> MutableRelationships.create());
                other.track(rel);
            }
        }
        // Serialize and apply
        // Keep the main command for return
        RelationshipsCommand rootCommand = null;
        var commands = new ArrayList<StorageCommand>();
        for (var currNodeId : nodes.keySet()) {
            var n = nodes.get(currNodeId);
            var command = serializeNoApply(currNodeId, n);
            if (currNodeId == nodeId) {
                rootCommand = command;
            }
            commands.add(command);
        }
        apply(commands);
        return rootCommand;
    }

    // Number of created big property records, not necessarily number of big properties
    private void assertNBigValueCreations(RelationshipsCommand command, int n) {
        if (n == 0) {
            assertThat(command.createdBigValueRecords).isNull();
        } else {
            assertThat(command.createdBigValueRecords.size()).isEqualTo(n);
        }
    }

    // Number of deleted big property records, not necessarily number of big properties
    private void assertNBigValueDeletions(RelationshipsCommand command, int n) {
        if (n == 0) {
            assertThat(command.deletedBigValueRecords).isNull();
        } else {
            assertThat(command.deletedBigValueRecords.size()).isEqualTo(n);
        }
    }

    private void assertHasBloomFilter(byte[] x1) {
        assertThat(NodeRelsFormat.relationshipX1DataHeaderMayHaveDense(
                        NodeRelsFormat.readRelationshipX1DataHeader(BlockByteBuffer.wrap(x1))))
                .isTrue();
    }

    private void assertNoSparseIndexData(RelationshipsCommand command) {
        assertThat(command.sparseIndexData).isNull();
    }

    private void createIndexOnType7Properties3And5() {
        createIndex(7, 3, 5);
    }

    private void createIndex(int typeId, int... keyIds) {
        var indexOfXandY = forSchema(SchemaDescriptors.forRelType(typeId, keyIds))
                .withName(typeId + Arrays.toString(keyIds))
                .materialise(1000L);
        var commands = new ArrayList<StorageCommand>();
        commands.add(new BlockCommand.Schema(
                BlockCommandReaderFactory.INSTANCE.get(logMetadataProvider.kernelVersion()),
                indexOfXandY,
                Mode.CREATE));
        apply(commands);
    }

    private void assertDenseRelationships(RelationshipsCommand command, RelTemplate expectedDense) {
        var actualDense = denseRelsFromCommand(command);
        expectedDense = expectedDense == null ? new RelTemplate() : expectedDense;
        assertThat(actualDense).isEqualTo(expectedDense);
    }

    private RelTemplate denseRelsFromCommand(RelationshipsCommand command) {
        var template = new RelTemplate();
        var currentType = new RelType(-1);
        for (var denseRelationship : command.denseRelationships) {
            if (currentType.type != denseRelationship.type) {
                currentType = new RelType(denseRelationship.type);
                template.add(currentType);
            }
            var propsBuffer = BlockByteBuffer.wrap(denseRelationship.data, 0, denseRelationship.data.length);
            var relationshipId = RelationshipId.fromCompact(
                    denseRelationship.compactRelationshipId,
                    command.nodeId,
                    denseRelationship.otherNodeId,
                    denseRelationship.type,
                    denseRelationship.outgoing);
            var rel = new Rel()
                    .relationshipId(relationshipId)
                    .other(denseRelationship.otherNodeId)
                    .outgoing(denseRelationship.outgoing)
                    .props(readProperties(propsBuffer));
            currentType.add(rel);
        }
        return template;
    }

    private static void createAndTrackRelsOfType(long nodeId, RelType t, MutableRelationships mutable) {
        for (var rel : t.rels) {
            var relationship = rel.create(nodeId);
            mutable.track(relationship);
        }
    }

    private RelType addNRelationships(
            RelType type, int n, ArrayList<StorageProperty> props, MutableLong nextRelationshipId) {
        while (n-- > 0) {
            type.add(new Rel().other(otherNodeId()).props(props).relationshipId(nextRelationshipId.getAndIncrement()));
        }
        return type;
    }

    private static class RelTemplate {
        ArrayList<RelType> types = new ArrayList<>();

        RelTemplate add(RelType t) {
            types.add(t);
            return this;
        }

        RelTemplate add(RelType[] ts) {
            Collections.addAll(types, ts);
            return this;
        }

        RelTemplate add(int index, RelType t) {
            types.add(index, t);
            return this;
        }

        RelType getType(int type) {
            for (var t : types) {
                if (t.type == type) {
                    return t;
                }
            }
            return null;
        }

        @Override
        public String toString() {
            return format("Types:[%s%n]", StringUtils.join(types, format("%n\t")));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (RelTemplate) o;
            return types.equals(that.types);
        }

        @Override
        public int hashCode() {
            return Objects.hash(types);
        }
    }

    private static class RelType {
        int type = 1;
        ArrayList<Rel> rels = new ArrayList<>();

        RelType() {}

        RelType(int type) {
            this.type = type;
        }

        RelType type(int type) {
            this.type = type;
            return this;
        }

        RelType add(Rel rel) {
            if (rels == null) {
                rels = new ArrayList<>();
            }
            rel.type = type;
            rels.add(rel);
            return this;
        }

        @Override
        public String toString() {
            return format("Type %d: [%s]", type, StringUtils.join(rels, ", "));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (RelType) o;
            if (type != that.type) {
                return false;
            }
            return rels.equals(that.rels);
        }

        @Override
        public int hashCode() {
            return Objects.hash(type, rels);
        }
    }

    private static class Rel {
        long otherNodeId = -1;
        long relationshipId;
        List<StorageProperty> props = new ArrayList<>();
        RelationshipDirection direction = RelationshipDirection.OUTGOING;
        int type;

        Rel other(long id) {
            otherNodeId = id;
            return this;
        }

        Rel relationshipId(long id) {
            relationshipId = id;
            return this;
        }

        Rel prop(StorageProperty prop) {
            props.add(prop);
            return this;
        }

        Rel props(List<StorageProperty> props) {
            this.props = props;
            return this;
        }

        // Makes sure that this rel has its own copy of properties
        Rel cloneProps() {
            var copy = new ArrayList<>(props);
            this.props = copy;
            return this;
        }

        Rel bigProp(int key) {
            props.add(new PropertyKeyValue(key, Values.of(new int[1000])));
            return this;
        }

        Rel direction(RelationshipDirection d) {
            direction = d;
            return this;
        }

        Rel outgoing(boolean out) {
            // TODO: Loop!
            if (out) {
                direction = RelationshipDirection.OUTGOING;
            } else {
                direction = RelationshipDirection.INCOMING;
            }
            return this;
        }

        boolean outgoing() {
            return direction == RelationshipDirection.OUTGOING;
        }

        Relationship get(long nodeId) {
            return Relationship.update(relationshipId, nodeId, otherNodeId, type, outgoing());
        }

        Relationship delete(long nodeId) {
            return Relationship.delete(relationshipId, nodeId, otherNodeId, type, outgoing());
        }

        Relationship create(long nodeId) {
            return Relationship.create(relationshipId, nodeId, otherNodeId, type, outgoing(), props);
        }

        @Override
        public String toString() {
            var dir = direction == RelationshipDirection.OUTGOING
                    ? "->"
                    : (direction == RelationshipDirection.INCOMING ? "<-" : "<>");
            return format("[%d]%s%d(%s)", relationshipId, dir, otherNodeId, props != null ? props.toString() : "null");
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (Rel) o;
            if (otherNodeId != that.otherNodeId
                    || relationshipId != that.relationshipId
                    || direction != that.direction) {
                return false;
            }
            // Force reading of big properties
            forceReadingBigProperties();
            that.forceReadingBigProperties();
            return props.equals(that.props);
        }

        private void forceReadingBigProperties() {
            for (int i = 0; i < props.size(); i++) {
                props.set(
                        i,
                        new PropertyKeyValue(
                                i,
                                PropertyValueFormat.ensureEagerlyRead(
                                        props.get(i).value(), INSTANCE)));
            }
        }

        @Override
        public int hashCode() {
            return Objects.hash(otherNodeId, relationshipId, type, direction);
        }
    }

    private RelTemplate readRels(BlockFormatVersion version, byte[] x1, DynamicRecord xd, long nodeId) {
        var x1Record = X1Record.fromData(nodeId, version, x1, xd);
        var recordReader = NodeRelsFormat.reader(DEFAULT_INTERNAL_RECORD_SIZES);
        recordReader.initialize(x1Record, xd);
        return readSparseRels(recordReader, nodeId);
    }

    private RelTemplate readSparseRels(NodeRelsFormat.Reader recordReader, long nodeId) {
        var relTypes = new RelTemplate();
        var sparseTypesBuffer = recordReader.getSparseTypesBufferFromLoaded();
        if (sparseTypesBuffer == null) {
            return relTypes;
        }
        var relsReader = new SparseRelationshipsFormat.Reader();
        relsReader.initialize(sparseTypesBuffer, nodeId, sparseTypesBuffer.limit() - sparseTypesBuffer.position());
        while (relsReader.nextGroup()) {
            var t = new RelType().type(relsReader.currentType());
            while (relsReader.nextRelationship()) {
                var r = new Rel();
                r.direction(relsReader.currentDirection());
                r.relationshipId(relsReader.currentRelationshipId());
                r.other(relsReader.currentOtherNodeId());
                var propsBuffer = BlockByteBuffer.wrap(
                        sparseTypesBuffer.array(),
                        relsReader.currentPropertiesOffset(),
                        relsReader.currentPropertiesSize());
                r.props(readProperties(propsBuffer));
                t.add(r);
            }
            relTypes.add(t);
        }
        return relTypes;
    }

    private RelTemplate readDenseRels(long nodeId) {
        var template = new RelTemplate();
        try {
            try (var cursor = stores.denseStore.allocateCursor(cursorContext, INSTANCE)) {
                stores.denseStore.getRelationships(cursor, nodeId, ANY_RELATIONSHIP_TYPE, BOTH, NULL, false, true);
                RelType currentType = new RelType(-1);
                while (cursor.next()) {
                    if (currentType.type != cursor.type()) {
                        currentType = new RelType(cursor.type());
                        template.add(currentType);
                    }
                    var rel = new Rel()
                            .relationshipId(cursor.relationshipId())
                            .other(cursor.neighbourNodeId())
                            .direction(cursor.direction())
                            .props(readDenseProperties(cursor));
                    currentType.add(rel);
                }
            }
        } catch (IOException e) {
            assertThat(true).isFalse();
        }
        return template;
    }

    private ArrayList<StorageProperty> readDenseProperties(DenseRelationshipCursor cursor) {
        cursor.properties(propertyCursor, ALL_PROPERTIES);
        var props = new ArrayList<StorageProperty>();
        while (propertyCursor.next()) {
            props.add(new PropertyKeyValue(propertyCursor.propertyKey(), propertyCursor.propertyValue()));
        }
        return props;
    }

    private void assertReadDenseRelationships(RelTemplate expectedDense) {
        var actualDense = readDenseRels(nodeId);
        expectedDense = expectedDense == null ? new RelTemplate() : expectedDense;
        assertThat(actualDense).isEqualTo(expectedDense);
    }

    private RelationshipId.LocalScheme defaultScheme() {
        return RelationshipId.LocalScheme.get(1, 1, true);
    }
}
