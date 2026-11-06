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
import static java.util.stream.Stream.concat;
import static java.util.stream.StreamSupport.stream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.collections.api.factory.primitive.IntSets.immutable;
import static org.neo4j.internal.blockformat.MutableRelationships.relationshipDataToString;
import static org.neo4j.internal.helpers.collection.Iterators.single;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.function.Predicates;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueCategory;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorValue;

class BlockCommandDumpTest extends AbstractBlockStorageEngineTest {
    private static final SchemaDescriptor NODE_INDEX_SCHEMA = SchemaDescriptors.forLabel(5, 10);

    @Test
    void shouldDumpCreatedEmptyNode() throws Exception {
        // given
        var nodeId = new MutableLong();

        // when
        var tx = createAndApplyTransaction(
                (target, context, storeCursors) -> nodeId.setValue(createNode(target, context)));

        // then
        var nodeContents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertThat(nodeContents).contains(format("CREATE node[%d]", nodeId.longValue()));
        var relationshipsContents =
                findSingleCommandInSingleTx(tx, RelationshipsCommand.class).toString();
        assertThat(relationshipsContents).contains(format("CREATE relationships for node[%d]", nodeId.longValue()));
    }

    @Test
    void shouldDumpCreatedNode() throws Exception {
        // given
        var labels = immutable.of(1, 3);
        var properties = randomStorageProperties(3);

        // when
        var tx = createAndApplyTransaction(
                (target, context, storeCursors) -> createNode(target, context, labels, properties));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertContainsLogicalXNodeContents(contents, labels, properties);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 5, 8, 10, 100, 1000, VectorValue.MAX_VECTOR_DIMENSIONS})
    void shouldDumpVectorPointersProperly(int dims) throws Exception {
        var val = Values.int64Vector(random.randomValues().nextLongArrayRaw(dims, dims));
        List<StorageProperty> properties = List.of(new PropertyKeyValue(1, val));
        var labels = immutable.of(1, 3);
        var tx = createAndApplyTransaction(
                (target, context, storeCursors) -> createNode(target, context, labels, properties));
        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertContainsLogicalXNodeContents(contents, labels, properties);
    }

    @Test
    void shouldDumpVectorStoreCreateCommand() throws Exception {
        var dimension = random.nextInt(0, 10);
        var vectorValueType = random.among(random.configuration().allowedTypes().toList().stream()
                .filter(t -> t.valueGroup.category() == ValueCategory.VECTOR)
                .toList());
        var coordinateType = ((VectorValue) random.nextValue(vectorValueType)).coordinateType();
        var tx = createAndApplyTransaction((target, context, storeCursors) ->
                target.visitCreateVectorStore(new TxStateVisitor.VectorStoreIdType(coordinateType, dimension)));
        // then
        var contents = findSingleCommandInSingleTx(tx, BlockCommand.VectorStoreCreateCommand.class)
                .toString();
        assertThat(contents).isEqualTo("VectorStoreCreate[%s, %d]".formatted(coordinateType, dimension));
    }

    @Test
    void shouldDumpUpdatedNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        var labels = immutable.of(random.selection(new int[] {0, 1, 2, 3}, 1, 3, false));
        var properties = randomStorageProperties(3);
        createAndApplyTransaction(((target, context, storeCursors) -> nodeId.setValue(createNode(target, context))));

        // when
        var tx = createAndApplyTransaction(((target, context, storeCursors) -> {
            target.visitNodeLabelChanges(nodeId.longValue(), labels, immutable.empty());
            target.visitNodePropertyChanges(nodeId.longValue(), properties, immutable.empty());
        }));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertThat(contents).contains(format("UPDATE node[%d]", nodeId.longValue()));
        assertContainsLogicalXNodeContents(contents, labels, properties);
    }

    @Test
    void shouldDumpDeletedNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        var labels = immutable.of(random.selection(new int[] {0, 1, 2, 3}, 1, 3, false));
        var properties = randomStorageProperties(3);
        createAndApplyTransaction(
                ((target, context, storeCursors) -> nodeId.setValue(createNode(target, context, labels, properties))));

        // when
        var tx = createAndApplyTransaction(
                ((target, context, storeCursors) -> target.visitDeletedNode(nodeId.longValue())));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertThat(contents).contains(format("DELETE node[%d]", nodeId.longValue()));
    }

    @Test
    void shouldDumpHugeNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        List<StorageProperty> initialProperties = randomStorageProperties(NUM_NODE_PROPERTIES_HUGE_THRESHOLD);
        var initialTx = createAndApplyTransaction(((target, context, storeCursors) ->
                nodeId.setValue(createNode(target, context, immutable.empty(), initialProperties))));
        var initialContents =
                findSingleCommandInSingleTx(initialTx, NodeCommand.class).toString();
        assertThat(initialContents).contains("became huge");
        assertContainsLogicalProperties(initialContents, initialProperties);

        // when
        var changedProperties = randomChangedStorageProperties(initialProperties.subList(0, 1));
        var tx = createAndApplyTransaction((target, context, storeCursors) ->
                target.visitNodePropertyChanges(nodeId.longValue(), changedProperties, immutable.empty()));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertContainsLogicalProperties(contents, changedProperties);
    }

    @Test
    void shouldDumpIndexedCreatedNode() throws Exception {
        // given
        var labels = immutable.of(NODE_INDEX_SCHEMA.getLabelId());
        createIndex(NODE_INDEX_SCHEMA);
        List<StorageProperty> properties = List.of(
                new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), random.nextAlphaNumericTextValue(5, 5)));

        // when
        var tx = createAndApplyTransaction(
                ((target, context, storeCursors) -> createNode(target, context, labels, properties)));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertContainsLogicalXNodeContents(contents, labels, properties);
    }

    @Test
    void shouldDumpIndexedUpdatedNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        int labelId = NODE_INDEX_SCHEMA.getLabelId();
        int keyId = NODE_INDEX_SCHEMA.getPropertyId();
        var initialLabels = immutable.of(labelId + 1, labelId + 2);
        createIndex(NODE_INDEX_SCHEMA);
        List<StorageProperty> initialProperties =
                List.of(new PropertyKeyValue(keyId + 1, random.nextAlphaNumericTextValue(5, 5)));
        createAndApplyTransaction(((target, context, storeCursors) ->
                nodeId.setValue(createNode(target, context, initialLabels, initialProperties))));

        // when
        var addedLabels = immutable.of(labelId);
        var removedLabels = immutable.of(labelId + 1);
        List<StorageProperty> addedProperties =
                List.of(new PropertyKeyValue(keyId, random.nextAlphaNumericTextValue(5, 5)));
        var tx = createAndApplyTransaction(((target, context, storeCursors) -> {
            target.visitNodeLabelChanges(nodeId.longValue(), addedLabels, removedLabels);
            target.visitNodePropertyChanges(nodeId.longValue(), addedProperties, immutable.empty());
        }));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        var labels = immutable.ofAll(initialLabels).newWithAll(addedLabels).newWithoutAll(removedLabels);
        var properties =
                concat(initialProperties.stream(), addedProperties.stream()).toList();
        assertContainsLogicalXNodeContents(contents, labels, properties);
        assertThat(contents).contains(format("+%s", Arrays.toString(addedLabels.toSortedArray())));
        assertThat(contents).contains(format("-%s", Arrays.toString(removedLabels.toSortedArray())));
    }

    @Test
    void shouldDumpIndexedDeletedNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        var labels = immutable.of(random.selection(new int[] {0, 1, 2, 3}, 1, 3, false));
        var properties = randomStorageProperties(3);
        createIndex(NODE_INDEX_SCHEMA);
        createAndApplyTransaction(
                ((target, context, storeCursors) -> nodeId.setValue(createNode(target, context, labels, properties))));

        // when
        var tx = createAndApplyTransaction(
                ((target, context, storeCursors) -> target.visitDeletedNode(nodeId.longValue())));

        // then
        var contents = findSingleCommandInSingleTx(tx, NodeCommand.class).toString();
        assertThat(contents).contains(format("DELETE node[%d]", nodeId.longValue()));
    }

    // TODO shouldDumpIndexedHugeNode

    @Test
    void shouldCreateOntologyCommandWithCommittedBeforeValue() throws Exception {
        storageEngine.stores().ontology.write("old");

        var tx = createAndApplyTransaction(
                KernelVersion.GLORIOUS_FUTURE, (target, context, storeCursors) -> target.visitOntologyChange("new"));

        var contents = findSingleCommandInSingleTx(tx, BlockCommand.OntologyCommand.class)
                .toString();
        assertThat(contents).isEqualTo("Ontology[before:old, after:new]");
        assertThat(storageEngine.stores().ontology.get()).isEqualTo("new");
    }

    @Test
    void shouldNotCreateOntologyCommandWhenValueIsUnchanged() throws Exception {
        storageEngine.stores().ontology.write("same");

        var tx = createAndApplyTransaction(
                KernelVersion.GLORIOUS_FUTURE, (target, context, storeCursors) -> target.visitOntologyChange("same"));

        assertThat(stream(tx.commandBatch().spliterator(), false))
                .noneMatch(BlockCommand.OntologyCommand.class::isInstance);
    }

    @Test
    void shouldDumpAddedSparseRelationship() throws Exception {
        // when
        var nodeId = new MutableLong();
        var relationships = new ArrayList<RelationshipData>();
        var tx = createAndApplyTransaction(((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            long node2 = createNode(target, context);
            for (int i = 0; i < 2; i++) {
                relationships.add(createRelationship(
                        target, context, nodeId.longValue(), 1, node2, randomStorageProperties(2 + i)));
            }
        }));

        // then
        var contents = findSingleCommandInSingleTx(tx, RelationshipsCommand.class, r -> r.nodeId == nodeId.longValue())
                .toString();
        assertThat(contents).contains("X-Relationships:");
        for (var relationship : relationships) {
            assertThat(contents).contains(stringify(relationship, nodeId.longValue()));
            assertContainsLogicalProperties(contents, relationship.addedProperties());
        }
    }

    @Test
    void shouldDumpChangedSparseRelationships() throws Exception {
        // given
        var nodeId = new MutableLong();
        var nodeId2 = new MutableLong();
        var relationships = new ArrayList<RelationshipData>();
        createAndApplyTransaction(((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            nodeId2.setValue(createNode(target, context));
            for (int i = 0; i < 2; i++) {
                relationships.add(createRelationship(
                        target, context, nodeId.longValue(), 1, nodeId2.longValue(), randomStorageProperties(2 + i)));
            }
        }));

        // when
        var createdRelationship = new MutableObject<RelationshipData>();
        var tx = createAndApplyTransaction((target, context, storeCursors) -> {
            // delete one
            var deletedRelationship = relationships.removeFirst();
            deleteRelationship(target, deletedRelationship);

            // change properties of one
            var updatedRelationship = relationships.removeFirst();
            List<StorageProperty> addedProperties =
                    List.of(new PropertyKeyValue(99, random.nextAlphaNumericTextValue(5, 5)));
            updateRelationship(target, updatedRelationship, addedProperties, immutable.empty());
            relationships.add(new RelationshipData(
                    updatedRelationship.id(),
                    updatedRelationship.type(),
                    updatedRelationship.startNode(),
                    updatedRelationship.endNode(),
                    concat(updatedRelationship.addedProperties().stream(), addedProperties.stream())
                            .toList()));

            // create one
            createdRelationship.setValue(createRelationship(
                    target, context, nodeId2.longValue(), 2, nodeId.longValue(), randomStorageProperties(2)));
            relationships.add(createdRelationship.getValue());
        });

        // then
        var contents = findSingleCommandInSingleTx(tx, RelationshipsCommand.class, r -> r.nodeId == nodeId.longValue())
                .toString();
        assertThat(contents).contains("X-Relationships:");
        for (var relationship : relationships) {
            assertThat(contents).contains(stringify(relationship, nodeId.longValue()));
        }
        // it gets complicated with big values, i.e. which node side deletes it, and for updates the command
        // can't access the big value in the store. Therefor just check properties for the created relationship.
        assertContainsLogicalProperties(contents, createdRelationship.getValue().addedProperties());
    }

    @Test
    void shouldDumpDenseRelationships() throws Exception {
        // given
        var nodeId = new MutableLong();
        var nodeId2 = new MutableLong();
        int type = 1;
        createAndApplyTransaction(((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            nodeId2.setValue(createNode(target, context));
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                createRelationship(target, context, nodeId.longValue(), type, nodeId2.longValue(), emptyList());
            }
        }));

        // when
        var relationship = new MutableObject<RelationshipData>();
        var tx = createAndApplyTransaction((target, context, storeCursors) -> relationship.setValue(createRelationship(
                target, context, nodeId.longValue(), type, nodeId2.longValue(), randomStorageProperties(2))));

        // then
        var contents = findSingleCommandInSingleTx(tx, RelationshipsCommand.class, r -> r.nodeId == nodeId.longValue())
                .toString();
        assertThat(contents).contains(stringify(relationship.getValue(), nodeId.longValue()));
    }

    @Test
    void shouldDumpSparseHugeRelationships() throws Exception {
        // given
        var relationship = new MutableObject<RelationshipData>();
        List<StorageProperty> initialProperties = randomStorageProperties(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD);
        var initialTx = createAndApplyTransaction(((target, context, storeCursors) -> {
            var nodeId = createNode(target, context);
            relationship.setValue(createRelationship(target, context, nodeId, 1, nodeId, initialProperties));
        }));
        var initialContents = findSingleCommandInSingleTx(initialTx, RelationshipsCommand.class)
                .toString();
        assertContainsLogicalProperties(initialContents, relationship.getValue().addedProperties());

        // when
        var changedProperties = randomChangedStorageProperties(initialProperties.subList(0, 1));
        var tx = createAndApplyTransaction((target, context, storeCursors) ->
                updateRelationship(target, relationship.getValue(), changedProperties, immutable.empty()));

        // then
        var contents =
                findSingleCommandInSingleTx(tx, RelationshipsCommand.class).toString();
        for (var property : changedProperties) {
            assertThat(contents).contains(property.value().toString());
        }
    }

    private List<StorageProperty> randomChangedStorageProperties(List<StorageProperty> properties) {
        return properties.stream()
                .map(this::randomStoragePropertyNotMatchingValue)
                .toList();
    }

    private StorageProperty randomStoragePropertyNotMatchingValue(StorageProperty property) {
        return new PropertyKeyValue(property.propertyKeyId(), random.nextValueNotMatching(property.value()));
    }

    @Test
    void shouldDumpDenseHugeRelationships() throws Exception {
        // given
        var nodeId = new MutableLong();
        int type = 1;
        createAndApplyTransaction(((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                createRelationship(target, context, nodeId.longValue(), type, nodeId.longValue(), emptyList());
            }
        }));
        var relationship = new MutableObject<RelationshipData>();
        List<StorageProperty> initialProperties = randomStorageProperties(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD);
        var initialTx = createAndApplyTransaction(((target, context, storeCursors) -> relationship.setValue(
                createRelationship(target, context, nodeId.longValue(), type, nodeId.longValue(), initialProperties))));
        var initialContents = findSingleCommandInSingleTx(initialTx, RelationshipsCommand.class)
                .toString();
        assertContainsLogicalProperties(initialContents, relationship.getValue().addedProperties());

        // when
        var changedProperties = randomChangedStorageProperties(initialProperties.subList(0, 1));
        var tx = createAndApplyTransaction((target, context, storeCursors) ->
                updateRelationship(target, relationship.getValue(), changedProperties, immutable.empty()));

        // then
        var contents =
                findSingleCommandInSingleTx(tx, RelationshipsCommand.class).toString();
        assertContainsLogicalProperties(contents, changedProperties);
    }

    private <T extends StorageCommand> T findSingleCommandInSingleTx(
            StorageEngineTransaction tx, Class<T> commandClass) {
        return findSingleCommandInSingleTx(tx, commandClass, Predicates.alwaysTrue());
    }

    private <T extends StorageCommand> T findSingleCommandInSingleTx(
            StorageEngineTransaction tx, Class<T> commandClass, Predicate<T> filter) {
        assertThat(tx.next()).isNull();
        return single(stream(tx.commandBatch().spliterator(), false)
                .filter(commandClass::isInstance)
                .map(commandClass::cast)
                .filter(filter)
                .iterator());
    }

    private List<StorageProperty> randomStorageProperties(int count) {
        return IntStream.range(0, count).mapToObj(this::randomStorageProperty).toList();
    }

    private StorageProperty randomStorageProperty(int key) {
        return new PropertyKeyValue(key, randomPropertyValue());
    }

    private Value randomPropertyValue() {
        return random.nextValue();
    }

    private void assertContainsLogicalXNodeContents(
            String contents, IntSet labels, Collection<StorageProperty> properties) {
        assertContainsLogicalXLabels(contents, labels);
        assertContainsLogicalXProperties(contents, properties);
    }

    private void assertContainsLogicalXLabels(String contents, IntSet labels) {
        assertThat(contents).contains(format("X-Labels:%s", Arrays.toString(labels.toSortedArray())));
    }

    private void assertContainsLogicalXProperties(String contents, Collection<StorageProperty> properties) {
        assertThat(contents).contains("X-Properties:");
        assertContainsLogicalProperties(contents, properties);
    }

    private static void assertContainsLogicalProperties(String contents, Collection<StorageProperty> properties) {
        for (var property : properties) {
            if (property.value() instanceof VectorValue vector) {
                assertThat(contents)
                        .contains(
                                "VectorPointer{", ", dimensions:%s, value:%s}".formatted(vector.dimensions(), vector));
            } else {
                assertThat(contents).contains(property.value().toString());
            }
        }
    }

    private String stringify(RelationshipData relationship, long nodePov) {
        return relationshipDataToString(
                relationship.type(),
                relationship.direction(nodePov).matches(Direction.OUTGOING),
                relationship.neighbourNode(nodePov),
                relationship.id());
    }
}
