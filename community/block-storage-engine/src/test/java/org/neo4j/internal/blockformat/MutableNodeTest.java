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

import static java.util.Collections.emptyList;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.BlockByteBuffer.wrap;
import static org.neo4j.internal.blockformat.BlockCommand.Mode;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderNodeHasXLabels;
import static org.neo4j.internal.blockformat.NodeFormat.readNodeX1DataHeader;
import static org.neo4j.internal.schema.IndexPrototype.forSchema;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.values.storable.Values;

class MutableNodeTest extends AbstractMutableTest {
    private static final int INDEXED_LABEL = 8;
    private static final int INDEXED_KEY = 3;
    public static final int LABEL_BYTE_SPACING = 255;

    @Test
    void createEmpty() {
        // Serialize a new empty node
        var mutation = MutableNode.create();
        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.xd).isNull();
        assertNode(command.nodeId, version, command.x1, null, EMPTY_INT_ARRAY, emptyList());
        // No index data needed
        assertThat(command.indexData).isNull();
    }

    @Test
    void createWithOneLabel() {
        // Serialize a new node with one label. This assumes that this fits in x1.
        var mutation = MutableNode.create();
        var labels = IntSets.mutable.of(INDEXED_KEY);
        mutation.updateLabels(labels, IntSets.mutable.empty());

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.xd).isNull();
        assertNode(command.nodeId, version, command.x1, null, labels.toArray(), emptyList());
        // Any label should update token index
        assertThat(command.indexData).isNotNull();
    }

    @Test
    void createWithOneProperty() {
        // Serialize a new node with one simple property. This assumes that this fits in x1.
        var mutation = MutableNode.create();
        mutation.updateProperties(nodeId, listOfSingleSmallProperty(), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        // Should be a node creation command.
        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.xd).isNull();
        assertNode(command.nodeId, version, command.x1, null, EMPTY_INT_ARRAY, listOfSingleSmallProperty());
        // No index data needed
        assertThat(command.indexData).isNull();
    }

    @Test
    void createWithBigProperty() {
        // List of one
        var serializedProperties = listOfSingleBigProperty();
        var mutation = MutableNode.create();
        mutation.updateProperties(nodeId, listOfSingleBigProperty(), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        // There should be one record for the big value. Assumes bigProperty is small enough to fit in one record.
        assertThat(command.createdBigValueRecords.size()).isEqualTo(1);
        assertThat(command.deletedBigValueRecords).isNull();
        // Construct the expected properties, the big value should be a pointer to the first big value record.
        var expectedProperties = new ArrayList<StorageProperty>();
        expectedProperties.add(new PropertyKeyValue(
                serializedProperties.get(0).propertyKeyId(), getPointerValue(command.createdBigValueRecords.get(0))));
        assertThat(command.xd).isNull();
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isTrue();
        assertNode(command.nodeId, version, command.x1, null, EMPTY_INT_ARRAY, expectedProperties);
    }

    @Test
    void createWithLabelAndPropertyMatchingIndex() {
        // Create a node that matches the index
        createIndexOnLabel8Property3();
        var mutation = MutableNode.create();
        mutation.updateProperties(nodeId, listOfSingleProperty(INDEXED_KEY, "val"), IntLists.immutable.empty());
        mutation.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());

        var command = serialize(nodeId, mutation);

        // There should be index data to signal that indexes needs to be considered
        assertThat(command.indexData).isNotNull();
        // No need for anything in the index data
        assertThat(command.indexData.labelsBefore).isNull();
        assertThat(command.indexData.unchangedProperties).isNull();
        assertThat(command.indexData.valuesBefore).isNull();
    }

    @Test
    void createWithLabelInX1AndPropertiesInXd() {
        var mutation = MutableNode.create();
        // Assume that one label fits in x1 even though many properties.
        var labels = IntSets.mutable.of(3);
        mutation.updateLabels(labels, IntSets.mutable.empty());
        // Get a list of properties big enough to force xd
        mutation.updateProperties(nodeId, listOfPropertiesForXd(), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        assertNode(
                command.nodeId,
                version,
                command.x1,
                command.xd,
                labels.toArray(),
                listOfPropertiesForXd(),
                true,
                true,
                false);
    }

    @Test
    void createWithPropertyInX1AndLabelsInXd() {
        var mutation = MutableNode.create();
        // Add a bunch of labels to outgrow x1
        var labels = labelsForXd();
        mutation.updateLabels(labels, IntSets.mutable.empty());
        // Add just a single property that should fit in x1
        var properties = listOfSingleProperty(1, "x");
        mutation.updateProperties(nodeId, properties, IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.CREATE);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isTrue();
        assertNode(
                command.nodeId, version, command.x1, command.xd, labels.toSortedArray(), properties, true, false, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateLabelWithLabelInX1AndPropertiesInXd(boolean lenient) {
        final int beforeLabel = 3;
        setupNode(nodeId, n -> {
            n.updateLabels(IntSets.mutable.of(beforeLabel), IntSets.mutable.empty());
            n.updateProperties(nodeId, listOfPropertiesForXd(), IntLists.immutable.empty());
        });
        // Change the label on the node. This should only affect x1.
        var mutation = MutableNode.update(lenient);
        int afterLabel = beforeLabel + 1;
        mutation.updateLabels(IntSets.immutable.of(afterLabel), IntSets.immutable.of(beforeLabel));

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Serialization should not affect xd at all and only labels should be marked as changed.
        // No indexes are setup so there should be no index data.
        assertThat(command.x1).isNotNull();
        assertThat(command.unchangedXdId).isNotEqualTo(BlockConstants.NULL);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isFalse();
        assertNode(command.nodeId, version, command.x1, null, new int[] {afterLabel}, null);
        // Index data should contain the previous labels even if no indexes are configured.
        // Needed for token index updates.
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, new int[] {beforeLabel});
        assertThat(command.indexData.unchangedProperties).isNull();
        assertThat(command.indexData.valuesBefore).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updatePropertyWithLabelInX1AndPropertiesInXd(boolean lenient) {
        final int label = 3;
        var properties = listOfPropertiesForXd();
        var setupCommand = setupNode(nodeId, n -> {
            n.updateLabels(IntSets.mutable.of(label), IntSets.mutable.empty());
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
        });

        // Update one property, pick one in the middle and update the node with it
        var mutation = MutableNode.update(lenient);
        var propertyIndex = properties.size() / 2;
        var updated = new PropertyKeyValue(properties.remove(propertyIndex).propertyKeyId(), Values.of(-1));
        properties.add(propertyIndex, updated);
        mutation.updateProperties(nodeId, List.of(updated), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Since labels are in x1 and properties are in xd and only properties have been changed,
        // only xd needs to be updated.
        assertThat(command.x1).isNull();
        assertThat(command.xd).isNotNull();
        assertThat(command.labelsChanged()).isFalse();
        assertThat(command.propertiesChanged()).isTrue();
        assertNode(command.nodeId, version, setupCommand.x1, command.xd, null, properties);
        // No indexes defined and no label change, there should be no index data
        assertThat(command.indexData).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateUpdatePropertyWithMatchingIndex(boolean lenient) {
        // Verifies command index data
        // Create a node that matches the label and property of the index
        createIndexOnLabel8Property3();
        // Setup some properties where only one is relevant for indexing
        var propertiesBefore = new ArrayList<StorageProperty>();
        propertiesBefore.add(new PropertyKeyValue(1, Values.of("a")));
        propertiesBefore.add(new PropertyKeyValue(INDEXED_KEY, Values.of("x")));
        propertiesBefore.add(new PropertyKeyValue(7, Values.of("z")));
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, propertiesBefore, IntLists.immutable.empty());
            n.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        });

        // Update the matching property
        var mutation = MutableNode.update(lenient);
        mutation.updateProperties(nodeId, listOfSingleProperty(INDEXED_KEY, "y"), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);
        assertThat(command.labelsChanged()).isFalse();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.indexData).isNotNull();
        // No change to labels, no need for previous labels
        assertThat(command.indexData.labelsBefore).isNull();
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
        // There should be a before value for the changed property
        assertProperties(command.indexData.valuesBefore, listOfSingleProperty(INDEXED_KEY, "x"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateRemovePropertyWithMatchingIndex(boolean lenient) {
        // Verifies command index data
        // Create a node that matches the label and property of the index
        createIndexOnLabel8Property3();
        // Setup some properties where only one is relevant for indexing
        var propertiesBefore = new ArrayList<StorageProperty>();
        propertiesBefore.add(new PropertyKeyValue(1, Values.of("a")));
        propertiesBefore.add(new PropertyKeyValue(INDEXED_KEY, Values.of("x")));
        propertiesBefore.add(new PropertyKeyValue(7, Values.of("z")));
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, propertiesBefore, IntLists.immutable.empty());
            n.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        });

        // Remove the matching property
        var mutation = MutableNode.update(lenient);
        mutation.updateProperties(nodeId, emptyList(), IntLists.mutable.of(INDEXED_KEY));

        var command = serialize(nodeId, mutation);
        assertThat(command.labelsChanged()).isFalse();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.indexData).isNotNull();
        // No change to labels, no need for previous labels
        assertThat(command.indexData.labelsBefore).isNull();
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
        // There should be a before value for the changed property
        assertProperties(command.indexData.valuesBefore, listOfSingleProperty(INDEXED_KEY, "x"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateAddPropertyWithMatchingIndex(boolean lenient) {
        // Verifies command index data
        // Create a node that does NOT match the property of the index (but the label)
        createIndexOnLabel8Property3();
        var propertiesBefore = new ArrayList<StorageProperty>();
        propertiesBefore.add(new PropertyKeyValue(1, Values.of("a")));
        propertiesBefore.add(new PropertyKeyValue(7, Values.of("z")));
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, propertiesBefore, IntLists.immutable.empty());
            n.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        });

        // Add the matching property
        var mutation = MutableNode.update(lenient);
        mutation.updateProperties(nodeId, listOfSingleProperty(INDEXED_KEY, "y"), IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);
        assertThat(command.labelsChanged()).isFalse();
        assertThat(command.propertiesChanged()).isTrue();
        assertThat(command.indexData).isNotNull();
        // No change to labels, no need for previous labels
        assertThat(command.indexData.labelsBefore).isNull();
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
        // No need for before values since it is present in command
        assertThat(command.indexData.valuesBefore).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateAddLabelWithMatchingIndex(boolean lenient) {
        // Verifies command index data
        // Create a node that does NOT match the label of the index (but the property)
        createIndexOnLabel8Property3();
        var propertiesBefore = new ArrayList<StorageProperty>();
        propertiesBefore.add(new PropertyKeyValue(1, Values.of("a")));
        propertiesBefore.add(new PropertyKeyValue(INDEXED_KEY, Values.of("x")));
        propertiesBefore.add(new PropertyKeyValue(7, Values.of("z")));
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, propertiesBefore, IntLists.immutable.empty());
            n.updateLabels(IntSets.mutable.of(1), IntSets.immutable.empty());
        });

        // Add the matching label
        var mutation = MutableNode.update(lenient);
        mutation.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isFalse();
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, new int[] {1});
        assertThat(command.indexData.valuesBefore).isNull();
        assertThat(command.indexData.unchangedProperties).isEqualTo(new int[] {INDEXED_KEY});
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateAddLabelWithMatchingIndexLabelsInX1PropertiesInXd(boolean lenient) {
        // Verifies command index data
        // Create a node that does NOT match the label of the index (but the property)
        createIndexOnLabel8Property3();
        var properties = listOfPropertiesForXd();
        // Just assert that the utility function adds property 3
        StorageProperty indexedProp = null;
        for (var p : properties) {
            if (p.propertyKeyId() == INDEXED_KEY) {
                indexedProp = p;
                break;
            }
        }
        assertThat(indexedProp).isNotNull();
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
            n.updateLabels(IntSets.mutable.of(1), IntSets.immutable.empty());
        });
        // Add the matching label
        var mutation = MutableNode.update(lenient);
        mutation.updateLabels(IntSets.mutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isFalse();
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, new int[] {1});
        // This signals to the applier to pick up from the after value, in this case there
        // are no after values so it should be empty.
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
        assertProperties(command.indexData.valuesBefore, List.of(indexedProp));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateLabelsWithLabelInX1AndPropertiesInXdToBothInXd(boolean lenient) {
        // Verifies that labels are moved to xd when they don't fit in x1 anymore
        // Create node with one label and many properties, label will end up in x1.
        final int beforeLabel = 3;
        setupNode(nodeId, n -> {
            n.updateLabels(IntSets.mutable.of(beforeLabel), IntSets.mutable.empty());
            n.updateProperties(nodeId, listOfPropertiesForXd(), IntLists.immutable.empty());
        });
        // Add a bunch of labels so that x1 can't hold them anymore
        var mutation = MutableNode.update(lenient);
        var newLabels = labelsForXd();
        mutation.updateLabels(newLabels, IntSets.immutable.of(beforeLabel));

        // Serialization should flow into xd even though it hasn't been loaded yet and new
        // dynamic record needs to be allocated.
        var command = serialize(nodeId, mutation);

        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isFalse();
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateOneLabelNoPropertyToOneLabelOneProperty(boolean lenient) {
        var beforeLabels = IntSets.mutable.of(3);
        setupNode(nodeId, n -> n.updateLabels(beforeLabels, IntSets.mutable.empty()));
        var props = new ArrayList<StorageProperty>();
        props.add(0, new PropertyKeyValue(1, Values.of(2)));
        var mutation = MutableNode.update(lenient);
        mutation.updateProperties(nodeId, props, IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        assertNode(command.nodeId, version, command.x1, null, beforeLabels.toArray(), props);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updatePropertySmallToBig(boolean lenient) {
        // Verifies that a property can grow to being big.
        var serializedProperties = new ArrayList<StorageProperty>();
        serializedProperties.add(0, new PropertyKeyValue(1, Values.of(2)));
        setupNode(nodeId, n -> n.updateProperties(nodeId, serializedProperties, IntLists.immutable.empty()));

        var mutation = MutableNode.update(lenient);
        serializedProperties.set(0, new PropertyKeyValue(1, Values.of(new int[1000])));
        mutation.updateProperties(nodeId, serializedProperties, IntLists.immutable.empty());

        var command = serialize(nodeId, mutation);

        // There should be one record for the big value. Assumes bigProperty is small enough to fit in one record.
        assertThat(command.createdBigValueRecords.size()).isEqualTo(1);
        // Construct the expected properties, the big value should be a pointer to the first big value record.
        var expectedProperties = new ArrayList<StorageProperty>();
        expectedProperties.add(new PropertyKeyValue(
                serializedProperties.get(0).propertyKeyId(), getPointerValue(command.createdBigValueRecords.get(0))));
        assertNode(command.nodeId, version, command.x1, null, EMPTY_INT_ARRAY, expectedProperties);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updatePropertyBigToSmall(boolean lenient) {
        // Verifies that a big property can shrink
        var props = new ArrayList<StorageProperty>();
        props.add(0, new PropertyKeyValue(1, Values.of(new int[1000])));
        var originalCommand = setupNode(nodeId, n -> n.updateProperties(nodeId, props, IntLists.immutable.empty()));

        var mutation = MutableNode.update(lenient);
        props.set(0, new PropertyKeyValue(1, Values.of(3)));
        mutation.updateProperties(nodeId, props, IntLists.immutable.empty());
        var command = serialize(nodeId, mutation);

        var expectedBigRecordId = originalCommand.createdBigValueRecords.get(0).id();
        assertThat(command.deletedBigValueRecords.size()).isEqualTo(1);
        assertThat(command.deletedBigValueRecords.get(0).id()).isEqualTo(expectedBigRecordId);
        assertNode(command.nodeId, version, command.x1, null, EMPTY_INT_ARRAY, props);
    }

    @Test
    void deleteEmpty() {
        // Setup an empty node to delete
        setupNode(nodeId, n -> {});
        var mutation = MutableNode.delete();

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.DELETE);
        assertThat(command.x1).isNull();
        assertThat(command.xd).isNull();
        assertThat(command.deletedXdId).isEqualTo(BlockConstants.NULL);
        assertThat(command.deletedXdSize).isEqualTo(0);
        // Nothing to remove from index
        assertThat(command.indexData).isNull();
    }

    @Test
    void deleteWithDynamic() {
        // Create a node that uses dynamic record
        setupNode(nodeId, n -> n.updateProperties(nodeId, listOfPropertiesForXd(), IntLists.immutable.empty()));
        var mutation = MutableNode.delete();

        var command = serialize(nodeId, mutation);

        // Should be a node deletion command with before values for x1 and xd,
        // no after values since node has been deleted.
        assertThat(command.mode).isEqualTo(Mode.DELETE);
        assertThat(command.x1).isNull();
        assertThat(command.xd).isNull();
        assertThat(command.deletedXdId).isNotEqualTo(BlockConstants.NULL);
        assertThat(command.deletedXdSize).isGreaterThan(0);
        // Nothing to remove from index since there are no labels
        assertThat(command.indexData).isNull();
    }

    @Test
    void deleteWithBigProperty() {
        var originalCommand = setupNode(
                nodeId, n -> n.updateProperties(nodeId, listOfSingleBigProperty(), IntLists.immutable.empty()));
        var mutation = MutableNode.delete();

        var command = serialize(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.DELETE);
        var expectedBigRecordId = originalCommand.createdBigValueRecords.get(0).id();
        assertThat(command.deletedBigValueRecords.size()).isEqualTo(1);
        assertThat(command.deletedBigValueRecords.get(0).id()).isEqualTo(expectedBigRecordId);
        assertThat(command.deletedXdId).isEqualTo(BlockConstants.NULL);
        assertThat(command.deletedXdSize).isEqualTo(0);
        // Nothing to remove from index since there are no labels
        assertThat(command.indexData).isNull();
    }

    @Test
    void deleteWithLabel() {
        // Create a node with any label but no index
        var labels = IntSets.mutable.of(1, 1000);
        setupNode(nodeId, n -> n.updateLabels(labels, IntSets.immutable.empty()));
        var mutation = MutableNode.delete();

        var command = serialize(nodeId, mutation);
        assertThat(command.mode).isEqualTo(Mode.DELETE);
        // Any label change should remove from token index
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, labels.toSortedArray());
        assertThat(command.indexData.valuesBefore).isNullOrEmpty();
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
    }

    @Test
    void deleteWithMatchingIndex() {
        // Verifies command index data
        // Create a node that matches the label and property of the index
        createIndexOnLabel8Property3();
        // Setup some properties where only one is relevant for indexing
        var labels = IntSets.mutable.of(INDEXED_LABEL, 1000);
        var propertiesBefore = new ArrayList<StorageProperty>();
        propertiesBefore.add(new PropertyKeyValue(1, Values.of("a")));
        propertiesBefore.add(new PropertyKeyValue(INDEXED_KEY, Values.of("x")));
        propertiesBefore.add(new PropertyKeyValue(7, Values.of("z")));
        setupNode(nodeId, n -> {
            n.updateProperties(nodeId, propertiesBefore, IntLists.immutable.empty());
            n.updateLabels(labels, IntSets.immutable.empty());
        });
        var mutation = MutableNode.delete();

        var command = serialize(nodeId, mutation);
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, labels.toSortedArray());
        assertProperties(command.indexData.valuesBefore, listOfSingleProperty(INDEXED_KEY, "x"));
        assertThat(command.indexData.unchangedProperties).isNullOrEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {10_000, 100_000}) // one will hit size limit and the other the buffer limit
    void createWithHugeNumberOfLabels(int numLabels) {
        // given
        var labels = IntSets.mutable.ofAll(IntStream.range(0, numLabels));

        // when
        var mutation = MutableNode.create();
        mutation.updateLabels(labels, IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.hasHugeLabels).isTrue();
        assertThat(command.addedHugeLabels()).isEqualTo(labels.toSortedArray());
    }

    // test for labels + properties > max XD size - forcing properties to be huge
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createWithLargeLabelsAndProperties(boolean update) {
        // given
        if (update) {
            setupNode(nodeId, n -> {});
        }
        var labels = IntSets.mutable.ofAll(IntStream.range(0, 7000));
        var properties = new ArrayList<StorageProperty>();
        for (int i = 0; i < 1_000; i++) {
            properties.add(new PropertyKeyValue(i, Values.intValue(0xFF000000 + i)));
        }

        // when
        var mutation = update ? MutableNode.update() : MutableNode.create();
        mutation.updateLabels(labels, IntSets.immutable.empty());
        mutation.updateProperties(nodeId, properties, IntLists.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.hasHugeLabels).isFalse();
        assertThat(command.hasHugeProperties).isTrue();
        assertThat(command.hugeEntityProperties.size()).isEqualTo(properties.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateCrossesHugeLabelsThreshold(boolean lenient) {
        // given
        var initialCommand =
                setupNode(nodeId, n -> n.updateLabels(IntSets.immutable.of(0, 1, 2), IntSets.immutable.empty()));
        assertThat(initialCommand.hasHugeLabels).isFalse();

        // when
        var mutation = MutableNode.update(lenient);
        var addedLabels = IntSets.immutable.ofAll(IntStream.range(10, 10_000));
        var removedLabels = IntSets.immutable.of(0, 1);
        mutation.updateLabels(addedLabels, removedLabels);
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.hasHugeLabels).isTrue();
        var expectedAddedLabels = IntSets.mutable.of(2);
        expectedAddedLabels.addAll(addedLabels);
        assertThat(command.addedHugeLabels).isEqualTo(expectedAddedLabels.toSortedArray());
        assertThat(command.removedHugeLabels).isEqualTo(removedLabels.toSortedArray());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateHugeLabels(boolean lenient) {
        // given
        var initialLabels = labelsForHuge();
        var initialCommand = setupNode(nodeId, n -> n.updateLabels(initialLabels, IntSets.immutable.empty()));
        assertThat(initialCommand.hasHugeLabels).isTrue();

        // when
        var mutation = MutableNode.update(lenient);
        int addedLabel = (random.nextInt(1, initialLabels.size()) * LABEL_BYTE_SPACING) - 1;
        int removedLabel = random.among(initialLabels.toArray());
        mutation.updateLabels(IntSets.immutable.of(addedLabel), IntSets.immutable.of(removedLabel));
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.addedHugeLabels).isEqualTo(new int[] {addedLabel});
        assertThat(command.removedHugeLabels).isEqualTo(new int[] {removedLabel});
    }

    @Test
    void deleteHugeLabels() {
        // given
        var labels = labelsForHuge();
        var initialCommand = setupNode(nodeId, n -> n.updateLabels(labels, IntSets.immutable.empty()));
        assertThat(initialCommand.hasHugeLabels).isTrue();

        // when
        var mutation = MutableNode.delete();
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.hadHugeLabels).isTrue();
        assertThat(command.hasHugeLabels).isTrue();
        assertThat(command.addedHugeLabels).isNull();
        assertThat(command.removedHugeLabels).isEqualTo(labels.toSortedArray());
    }

    @ParameterizedTest
    @CsvSource(value = {"false,false", "false,true", "true,false", "true,true"})
    void shouldCreateIndexDataForChangedHugeLabelsX1Properties(boolean lenient, boolean propertiesInXd) {
        // given
        var labels = IntSets.mutable.ofAll(labelsForHuge());
        labels.remove(INDEXED_LABEL);
        setupNode(nodeId, n -> {
            n.updateLabels(labels, IntSets.immutable.empty());
            var properties = propertiesInXd ? listOfPropertiesForXd() : listOfSingleSmallProperty();
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
        });
        createIndexOnLabel8Property3();

        // when
        var mutation = MutableNode.update(lenient);
        mutation.updateLabels(IntSets.immutable.of(INDEXED_LABEL), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.hadHugeLabels).isTrue();
        assertThat(command.hasHugeLabels).isTrue();
        assertThat(command.addedHugeLabels).isEqualTo(new int[] {INDEXED_LABEL});
        assertThat(command.indexData).isNotNull();
        // Because labels can be retrieved from huge entity store and since this index data array is inherently limited
        // we opt to read it from there instead of potentially going out-of-bounds when writing the before labels.
        assertThat(command.indexData.labelsBefore).isNull();

        assertThat(command.x1).isNull();
        assertThat(command.xd).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateLabelWithLabelInX1AndPropertiesInXdAndNewVersion(boolean lenient) {
        final int beforeLabel = 3;
        ArrayList<StorageProperty> properties = listOfPropertiesForXd();
        setupNode(nodeId, n -> {
            n.updateLabels(IntSets.mutable.of(beforeLabel), IntSets.mutable.empty());
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
        });
        // Change the label on the node. This should only affect x1.
        var mutation = MutableNode.update(lenient);
        int afterLabel = beforeLabel + 1;
        mutation.updateLabels(IntSets.immutable.of(afterLabel), IntSets.immutable.of(beforeLabel));

        // Serialize with a newer version
        var command = serializeFutureVersion(nodeId, mutation);

        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Serialization should affect both x1 and xd because it's being written with a newer version.
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertThat(command.unchangedXdId).isEqualTo(BlockConstants.NULL);
        assertThat(command.labelsChanged()).isTrue();
        assertThat(command.propertiesChanged()).isFalse();
        assertNode(
                command.nodeId,
                version /* This version doesn't mean anything, the command doesn't contain the version */,
                command.x1,
                command.xd,
                new int[] {afterLabel},
                properties);
        // Index data should contain the previous labels even if no indexes are configured.
        // Needed for token index updates.
        assertThat(command.indexData).isNotNull();
        assertLabels(command.indexData.labelsBefore, new int[] {beforeLabel});
        assertThat(command.indexData.unchangedProperties).isNull();
        assertThat(command.indexData.valuesBefore).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updatePropertyWithLabelInX1AndPropertiesInXdAndNewVersion(boolean lenient) {
        final int label = 3;
        var properties = listOfPropertiesForXd();
        setupNode(nodeId, n -> {
            n.updateLabels(IntSets.mutable.of(label), IntSets.mutable.empty());
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
        });

        // Update one property, pick one in the middle and update the node with it
        var mutation = MutableNode.update(lenient);
        var propertyIndex = properties.size() / 2;
        var updated = new PropertyKeyValue(properties.remove(propertyIndex).propertyKeyId(), Values.of(-1));
        properties.add(propertyIndex, updated);
        mutation.updateProperties(nodeId, List.of(updated), IntLists.immutable.empty());

        var command = serializeFutureVersion(nodeId, mutation);
        assertThat(command.mode).isEqualTo(Mode.UPDATE);
        // Labels are in x1 and properties are in xd and only properties have been changed,
        // but both need to be updated since there has been a version change.
        assertThat(command.x1).isNotNull();
        assertThat(command.xd).isNotNull();
        assertThat(command.unchangedXdId).isEqualTo(BlockConstants.NULL);
        assertThat(command.labelsChanged()).isFalse();
        assertThat(command.propertiesChanged()).isTrue();
        assertNode(
                command.nodeId,
                version /* This version doesn't mean anything, the command doesn't contain the version */,
                command.x1,
                command.xd,
                new int[] {label},
                properties);
        // No indexes defined and no label change, there should be no index data
        assertThat(command.indexData).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotUpdateX1ForPropertyUpdateOnNodeWithX1LabelsAndXdProperties(boolean setX1Labels) {
        // given
        long nodeId = 10;
        var properties = listOfPropertiesForXd();
        setupNode(nodeId, n -> {
            if (setX1Labels) {
                n.updateLabels(IntSets.immutable.of(1, 2, 3), IntSets.immutable.empty());
            }
            n.updateProperties(nodeId, properties, IntLists.immutable.empty());
        });

        // when
        var mutation = MutableNode.update();
        int newPropertyKeyId = properties.stream()
                        .mapToInt(StorageProperty::propertyKeyId)
                        .max()
                        .getAsInt()
                + 1;
        mutation.updateProperties(nodeId, listOfSingleProperty(newPropertyKeyId, 10), IntLists.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.x1).isNull();
        assertThat(command.xd).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotUpdateX1ForLabelUpdateOnNodeWithX1PropertiesAndXdLabels(boolean setX1Properties) {
        // given
        long nodeId = 10;
        var labels = labelsForXd();
        setupNode(nodeId, n -> {
            if (setX1Properties) {
                n.updateProperties(nodeId, listOfSingleProperty(0, 10), IntLists.immutable.empty());
            }
            n.updateLabels(labels, IntSets.immutable.empty());
        });

        // when
        var mutation = MutableNode.update();
        var newLabelId = labels.max() + 1;
        mutation.updateLabels(IntSets.immutable.of(newLabelId), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.x1).isNull();
        assertThat(command.xd).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldUpdateX1WhenGoingFromNoLabelsToXdLabels(boolean lenient) {
        // given
        long nodeId = 12;
        var initialProperties = listOfPropertiesForXdOfSizeOne();
        var setupCommand = setupNode(nodeId, n -> {
            // no labels, but properties in XD
            n.updateProperties(nodeId, initialProperties, IntLists.immutable.empty());
        });
        assertThat(setupCommand.xd()).isNotNull();
        assertThat(setupCommand.xd().idSize).isOne();
        assertThat(nodeX1HeaderNodeHasXLabels(readNodeX1DataHeader(wrap(setupCommand.x1))))
                .isFalse();
        long setupXdId = setupCommand.xdId();

        // when
        var mutation = MutableNode.update(lenient);
        var removedInitialProperties = IntLists.mutable.empty();
        initialProperties.forEach(p -> removedInitialProperties.add(p.propertyKeyId()));
        mutation.updateProperties(nodeId, emptyList(), removedInitialProperties);
        mutation.updateLabels(labelsForXd(), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.xd()).isNotNull();
        assertThat(command.xdId()).isEqualTo(setupXdId);
        assertThat(command.xd().idSize).isOne();
        assertThat(command.x1()).isNotNull();
        assertThat(nodeX1HeaderNodeHasXLabels(readNodeX1DataHeader(wrap(command.x1))))
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 8192})
    void shouldHandleIdempotentAddLabelLenient(int numOtherLabels) {
        // given
        var nodeId = 123;
        var initialLabels = byteSpacedLabels(numOtherLabels, 0);
        setupNode(nodeId, n -> n.updateLabels(initialLabels, IntSets.immutable.empty()));

        // when
        var mutation = MutableNode.update(true);
        mutation.updateLabels(IntSets.immutable.of(random.among(initialLabels.toArray())), IntSets.immutable.empty());
        var command = serialize(nodeId, mutation);

        // then
        assertThat(command.labelsChanged).isFalse();
        var removedAndAddedLabels = command.removedAndAddedLabels();
        assertThat(removedAndAddedLabels.getLeft().length).isZero();
        assertThat(removedAndAddedLabels.getRight().length).isZero();
        assertThat(command.xd()).isNull();
        assertThat(command.addedHugeLabels).isNull();
        assertThat(command.deletedXdId).isEqualTo(BlockConstants.NULL);
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        assertThat(nodeCursor.labels()).isEqualTo(initialLabels.toSortedArray());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 8192})
    void shouldHandleIdempotentRemoveLabelLenient(int numOtherLabels) {
        // given
        var nodeId = 123;
        var initialLabels = byteSpacedLabels(numOtherLabels, 0);
        setupNode(nodeId, n -> n.updateLabels(initialLabels, IntSets.immutable.empty()));

        // when
        var mutation = MutableNode.update(true);
        int nonExistentLabel = (random.nextInt(numOtherLabels) * LABEL_BYTE_SPACING) - 1;
        mutation.updateLabels(IntSets.immutable.empty(), IntSets.immutable.of(nonExistentLabel));
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // then
        assertThat(command.labelsChanged).isFalse();
        var removedAndAddedLabels = command.removedAndAddedLabels();
        assertThat(removedAndAddedLabels.getLeft().length).isZero();
        assertThat(removedAndAddedLabels.getRight().length).isZero();
        assertThat(command.xd()).isNull();
        assertThat(command.addedHugeLabels).isNull();
        assertThat(command.deletedXdId).isEqualTo(BlockConstants.NULL);
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        assertThat(nodeCursor.labels()).isEqualTo(initialLabels.toSortedArray());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 8192})
    void shouldHandleIdempotentRemovePropertyLenient(int numOtherProperties) {
        // given
        var nodeId = 543;
        var initialProperties = listOfProperties(numOtherProperties, 2);
        setupNode(nodeId, n -> n.updateProperties(nodeId, initialProperties, IntLists.immutable.empty()));

        // when
        var mutation = MutableNode.update(true);
        int nonExistentKey = random.nextInt(numOtherProperties) * 2 + 1;
        mutation.updateProperties(nodeId, emptyList(), IntLists.immutable.of(nonExistentKey));
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // then
        assertThat(command.propertiesChanged).isFalse();
        assertThat(command.deletedXdId).isEqualTo(BlockConstants.NULL);
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        assertThat(readProperties(nodeCursor)).isEqualTo(initialProperties);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 8192})
    void shouldHandleIdempotentAddAndRemoveLabelsLenient(int numInitialLabels) {
        // given
        var nodeId = 123;
        var initialLabels = byteSpacedLabels(numInitialLabels, 0);
        setupNode(nodeId, n -> n.updateLabels(initialLabels, IntSets.immutable.empty()));

        // when adding/removing a mix of existing/non-exsistent labels
        var mutation = MutableNode.update(true);
        var labelsToAdd = IntSets.mutable.empty();
        // label that the node already has
        labelsToAdd.add(random.nextInt(numInitialLabels) * LABEL_BYTE_SPACING);
        // label that the node doesn't already have
        labelsToAdd.add((random.nextInt(numInitialLabels) * LABEL_BYTE_SPACING) + 1);
        var labelsToRemove = IntSets.mutable.empty();
        // label that the node already has
        labelsToRemove.add(random.nextInt(numInitialLabels) * LABEL_BYTE_SPACING);
        // label that the node doesn't have
        labelsToRemove.add((random.nextInt(numInitialLabels) * LABEL_BYTE_SPACING) + 2);
        mutation.updateLabels(labelsToAdd, labelsToRemove);
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // then
        assertThat(command.labelsChanged).isTrue();
        assertRemovedAndAddedLabels(nodeId, initialLabels, command, labelsToAdd, labelsToRemove);
    }

    @Test
    void shouldHandleRandomChangesLenient() {
        // given
        var possibleTokens = byteSpacedLabels(20, 0);
        var numInitialLabels = random.nextBoolean() ? random.nextInt(10) : random.nextInt(possibleTokens.size());
        var initialLabels = IntSets.immutable.of(
                random.selection(possibleTokens.toSortedArray(), numInitialLabels, numInitialLabels, false));
        var initialProperties = new ArrayList<StorageProperty>();
        var numInitialProperties = random.nextBoolean() ? random.nextInt(10) : random.nextInt(possibleTokens.size());
        for (int key :
                random.selection(possibleTokens.toSortedArray(), numInitialProperties, numInitialProperties, false)) {
            initialProperties.add(new PropertyKeyValue(key, Values.intValue(key)));
        }
        setupNode(nodeId, n -> {
            n.updateLabels(initialLabels, IntSets.immutable.empty());
            n.updateProperties(nodeId, initialProperties, IntLists.immutable.empty());
        });

        // when
        var addedLabels =
                IntSets.immutable.of(random.selection(possibleTokens.toSortedArray(), 0, possibleTokens.size(), false));
        var removedLabels =
                IntSets.immutable.of(random.selection(possibleTokens.toSortedArray(), 0, possibleTokens.size(), false));
        var addedProperties = new ArrayList<StorageProperty>();
        var addedPropertyKeys = IntSets.mutable.empty();
        for (int key : random.selection(possibleTokens.toSortedArray(), 0, possibleTokens.size(), false)) {
            addedProperties.add(new PropertyKeyValue(key, Values.intValue(key)));
            addedPropertyKeys.add(key);
        }
        var removedProperties = IntSets.mutable
                .of(random.selection(possibleTokens.toSortedArray(), 0, possibleTokens.size(), false))
                .reject(addedPropertyKeys::contains);
        var mutation = MutableNode.update(true);
        mutation.updateLabels(addedLabels, removedLabels);
        mutation.updateProperties(nodeId, addedProperties, removedProperties);
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // then
        assertRemovedAndAddedLabels(nodeId, initialLabels, command, addedLabels, removedLabels);
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        var expectedProperties = new HashMap<Integer, StorageProperty>();
        for (var initialProperty : initialProperties) {
            expectedProperties.put(initialProperty.propertyKeyId(), initialProperty);
        }
        for (var addedProperty : addedProperties) {
            expectedProperties.put(addedProperty.propertyKeyId(), addedProperty);
        }
        removedProperties.forEach(expectedProperties::remove);
        assertThat(readProperties(nodeCursor))
                .isEqualTo(expectedProperties.values().stream()
                        .sorted(Comparator.comparingLong(StorageProperty::propertyKeyId))
                        .toList());
    }

    @ParameterizedTest
    @MethodSource("partLocations")
    void shouldOnlyUpdateNecessaryRecordsWhenPartsDontMove(Location labelsLocation, Location propertiesLocation) {
        // given
        long nodeId = 11;
        var initialLabels =
                switch (labelsLocation) {
                    case X1 -> IntSets.immutable.of(0);
                    case XD -> labelsForXd();
                    case HUGE -> labelsForHuge();
                };
        var initialProperties =
                switch (propertiesLocation) {
                    case X1 -> listOfSingleSmallProperty();
                    case XD -> listOfPropertiesForXd();
                    case HUGE -> listOfPropertiesForHuge();
                };
        setupNode(nodeId, n -> {
            n.updateLabels(initialLabels, IntSets.immutable.empty());
            n.updateProperties(nodeId, initialProperties, IntLists.immutable.empty());
        });

        // when updating one label and one property (assuming parts don't move)
        var mutation = MutableNode.update();
        // initial labels are byte-spaced e.g. 0, 256, 512 a.s.o. which means we can add label:1
        mutation.updateLabels(IntSets.immutable.of(1), IntSets.immutable.empty());
        var propertyToUpdate = initialProperties.get(0);
        mutation.updateProperties(
                nodeId,
                List.of(new PropertyKeyValue(propertyToUpdate.propertyKeyId(), Values.of(123f))),
                IntLists.immutable.empty());
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // then
        boolean x1ShouldBeUpdated = labelsLocation == Location.X1 || propertiesLocation == Location.X1;
        boolean xdShouldBeUpdated = labelsLocation == Location.XD || propertiesLocation == Location.XD;
        assertThat(command.x1 != null).isEqualTo(x1ShouldBeUpdated);
        assertThat(command.xd != null).isEqualTo(xdShouldBeUpdated);
    }

    @ParameterizedTest
    @MethodSource("partMoveLocations")
    void shouldOnlyUpdateNecessaryRecordsWhenPropertiesMove(Location preLocation, Location postLocation) {
        // given
        long nodeId = 12;
        var initialProperties =
                switch (preLocation) {
                    case X1 -> listOfSingleSmallProperty();
                    case XD -> listOfPropertiesForXd();
                    default -> throw new IllegalStateException(preLocation.toString());
                };
        setupNode(nodeId, n -> {
            n.updateLabels(labelsForHuge(), IntSets.immutable.empty());
            n.updateProperties(nodeId, initialProperties, IntLists.immutable.empty());
        });

        // when
        var mutation = MutableNode.update();
        mutation.updateLabels(IntSets.immutable.of(1), IntSets.immutable.empty());
        int highestKey = initialProperties.stream()
                .mapToInt(StorageProperty::propertyKeyId)
                .max()
                .getAsInt();
        switch (postLocation) {
            case X1 ->
                mutation.updateProperties(
                        nodeId,
                        List.of(new PropertyKeyValue(highestKey + 1, Values.of("abc"))),
                        IntSets.immutable.of(initialProperties.stream()
                                .mapToInt(StorageProperty::propertyKeyId)
                                .toArray()));
            case XD -> mutation.updateProperties(nodeId, listOfPropertiesForXd(), IntLists.immutable.empty());
            case HUGE -> mutation.updateProperties(nodeId, listOfPropertiesForHuge(), IntLists.immutable.empty());
        }
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // when
        assertThat(command.x1 != null)
                .isEqualTo(preLocation == Location.X1 || postLocation == Location.X1 || postLocation == Location.HUGE);
        assertThat(command.xd != null).isEqualTo(postLocation == Location.XD);
        assertThat(command.deletedXdId != BlockConstants.NULL).isEqualTo(preLocation == Location.XD);
    }

    @ParameterizedTest
    @MethodSource("partMoveLocations")
    void shouldOnlyUpdateNecessaryRecordsWhenLabelsMove(Location preLocation, Location postLocation) {
        // given
        long nodeId = 12;
        var initialLabels =
                switch (preLocation) {
                    case X1 -> IntSets.immutable.of(0);
                    case XD -> labelsForXd();
                    case HUGE -> throw new IllegalStateException(preLocation.toString());
                };
        setupNode(nodeId, n -> {
            n.updateLabels(initialLabels, IntSets.immutable.empty());
            n.updateProperties(nodeId, listOfPropertiesForHuge(), IntLists.immutable.empty());
        });

        // when
        var mutation = MutableNode.update();
        mutation.updateProperties(
                nodeId, List.of(new PropertyKeyValue(999999, Values.of(123))), IntLists.immutable.empty());
        int highestLabel = IntStream.of(initialLabels.toArray()).max().getAsInt();
        switch (postLocation) {
            case X1 -> mutation.updateLabels(IntSets.immutable.of(highestLabel + 1), initialLabels);
            case XD -> mutation.updateLabels(labelsForXd(highestLabel + 1), IntSets.immutable.empty());
            case HUGE -> mutation.updateLabels(labelsForHuge(highestLabel + 1), IntSets.immutable.empty());
        }
        var command = serialize(nodeId, mutation);
        apply(List.of(command));

        // when
        assertThat(command.x1 != null)
                .isEqualTo(preLocation == Location.X1 || postLocation == Location.X1 || postLocation == Location.HUGE);
        assertThat(command.xd != null).isEqualTo(postLocation == Location.XD);
        assertThat(command.deletedXdId != BlockConstants.NULL).isEqualTo(preLocation == Location.XD);
    }

    @Test
    void shouldHandleWildlyUnsanitizedLabelUpdates() {
        // given
        setupNode(nodeId, n -> {});

        // when
        int[] possibleLabels = IntStream.range(0, 100).toArray();
        MutableIntSet expectedLabels = IntSets.mutable.empty();
        for (int i = 0; i < 10_000; i++) {
            var mutation = MutableNode.update(true);
            IntSet added = IntSets.immutable.of(random.selection(possibleLabels, 0, possibleLabels.length / 2, false));
            IntSet removed =
                    IntSets.immutable.of(random.selection(possibleLabels, 0, possibleLabels.length / 2, false));
            mutation.updateLabels(added, removed);
            var command = serialize(nodeId, mutation);
            apply(List.of(command));
            expectedLabels.addAll(added);
            expectedLabels.removeAll(removed);

            // then
            nodeCursor.single(nodeId);
            assertThat(nodeCursor.next()).isTrue();
            assertThat(nodeCursor.labels()).isEqualTo(expectedLabels.toSortedArray());
        }
    }

    private void assertRemovedAndAddedLabels(
            long nodeId, IntSet initialLabels, NodeCommand command, IntSet labelsToAdd, IntSet labelsToRemove) {
        var expectedAddedLabels = labelsToAdd.reject(initialLabels::contains).reject(labelsToRemove::contains);
        var expectedRemovedLabels = labelsToRemove.select(initialLabels::contains);

        var removedAndAddedLabels = command.removedAndAddedLabels();
        assertThat(removedAndAddedLabels.getLeft()).isEqualTo(expectedRemovedLabels.toSortedArray());
        assertThat(removedAndAddedLabels.getRight()).isEqualTo(expectedAddedLabels.toSortedArray());

        var expectedLabels = IntSets.mutable.ofAll(initialLabels);
        expectedLabels.addAll(expectedAddedLabels);
        expectedLabels.removeAll(expectedRemovedLabels);
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        assertThat(nodeCursor.labels()).isEqualTo(expectedLabels.toSortedArray());
    }

    private static int[] readLabels(BlockByteBuffer data, int size) {
        var labelsReader = new LabelsFormat.Reader();
        int numLabels = labelsReader.initialize(data, size);
        int[] labels = new int[numLabels];
        for (int i = 0; labelsReader.next() && i < numLabels; i++) {
            labels[i] = labelsReader.label();
        }
        return labels;
    }

    private IntSet labelsForXd() {
        return labelsForXd(0);
    }

    private IntSet labelsForXd(int offset) {
        // Create as many labels as there are bytes in x1.
        return byteSpacedLabels(stores.recordSizes.x1NodeRecordUnitSize, offset);
    }

    private IntSet labelsForHuge() {
        return labelsForHuge(0);
    }

    private IntSet labelsForHuge(int offset) {
        return byteSpacedLabels(
                stores.dynamicNodeStore.recordUnitsPerPage * stores.dynamicNodeStore.recordUnitSize, offset);
    }

    private IntSet byteSpacedLabels(int count, int offset) {
        var labels = IntSets.mutable.empty();
        for (int i = 0; i < count; i++) {
            labels.add(offset + i * LABEL_BYTE_SPACING /*each label needs 1B*/);
        }
        return labels;
    }

    // If expectedLabels or expectedProperties are null the actual values are ignored.
    private void assertNode(
            long nodeId,
            BlockFormatVersion version,
            byte[] x1,
            DynamicRecord xd,
            int[] expectedLabels,
            List<StorageProperty> expectedProperties) {
        assertNode(nodeId, version, x1, xd, expectedLabels, expectedProperties, false, false, false);
    }

    private void assertNode(
            long nodeId,
            BlockFormatVersion version,
            byte[] x1,
            DynamicRecord xd,
            int[] expectedLabels,
            List<StorageProperty> expectedProperties,
            boolean assertOnLocations,
            boolean labelsInX1,
            boolean propertiesInX1) {
        var x1Record = X1Record.fromData(nodeId, version, x1, xd);
        var reader = new NodeFormat.Reader(x1Record, xd);
        if (assertOnLocations) {
            assertThat(labelsInX1).isEqualTo(reader.areLabelsInX1());
            assertThat(propertiesInX1).isEqualTo(reader.arePropertiesInX1());
        }

        if (expectedLabels != null) {
            var labels = EMPTY_INT_ARRAY;
            var labelsBuffer = reader.labelsBuffer();
            if (labelsBuffer != null) {
                labels = readLabels(labelsBuffer, labelsBuffer.limit());
            }
            assertThat(labels).isEqualTo(expectedLabels);
        }

        // Check properties, read from either x1 or xd
        if (expectedProperties != null) {
            assertProperties(reader.propertiesBuffer(), expectedProperties);
        }
    }

    private void assertLabels(byte[] encoded, int[] expected) {
        assertLabels(wrap(encoded), expected);
    }

    private void assertLabels(BlockByteBuffer encoded, int[] expected) {
        var actual = EMPTY_INT_ARRAY;
        if (encoded != null) {
            actual = readLabels(encoded, encoded.limit());
        }
        assertThat(actual).isEqualTo(expected);
    }

    // Helper to avoid repeating same parameters over and over
    private NodeCommand serialize(long nodeId, MutableNode mutation) {
        return mutation.serialize(nodeId, getSerializationContext(logMetadataProvider.kernelVersion(), version));
    }

    private NodeCommand serializeFutureVersion(long nodeId, MutableNode mutation) {
        return mutation.serialize(
                nodeId, getSerializationContext(KernelVersion.GLORIOUS_FUTURE, BlockFormatVersion.GLORIOUS_FUTURE));
    }

    // Utility function to build the original node that is to be changed
    // in the test. sets x1Before and xDBefore to contain the serialized
    // original node.
    private NodeCommand setupNode(long nodeId, Consumer<MutableNode> builder) {
        var node = MutableNode.create();
        builder.accept(node);
        var command = node.serialize(nodeId, getSerializationContext(logMetadataProvider.kernelVersion(), version));

        try (var applier =
                new MinimalTestBlockTransactionApplier(stores, NO_MONITOR, storeCursors, logMetadataProvider)) {
            applier.accept(command);
        }
        return command;
    }

    private GraphUpdates.SerializationContext getSerializationContext(
            KernelVersion kernelVersion, BlockFormatVersion blockFormatVersion) {
        return new GraphUpdates.SerializationContext(
                BlockCommandReaderFactory.INSTANCE.get(kernelVersion),
                blockFormatVersion,
                stores,
                null,
                commitSerializationBuffers,
                null,
                null,
                storeCursors,
                CursorContext.NULL_CONTEXT,
                EmptyMemoryTracker.INSTANCE,
                new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier),
                false,
                false,
                new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE));
    }

    private void createIndexOnLabel8Property3() {
        var index = forSchema(SchemaDescriptors.forLabel(INDEXED_LABEL, INDEXED_KEY))
                .withName("the-index")
                .materialise(1000L);
        var commands = new ArrayList<StorageCommand>();
        commands.add(new BlockCommand.Schema(
                BlockCommandReaderFactory.INSTANCE.get(logMetadataProvider.kernelVersion()),
                index,
                BlockCommand.Mode.CREATE));
        apply(commands);
    }

    private static Stream<Arguments> partLocations() {
        List<Arguments> permutations = new ArrayList<>();
        for (var labelsLocation : Location.values()) {
            for (var propertiesLocation : Location.values()) {
                permutations.add(Arguments.of(labelsLocation, propertiesLocation));
            }
        }
        return permutations.stream();
    }

    private static Stream<Arguments> partMoveLocations() {
        List<Arguments> permutations = new ArrayList<>();
        permutations.add(Arguments.of(Location.X1, Location.XD));
        permutations.add(Arguments.of(Location.X1, Location.HUGE));
        permutations.add(Arguments.of(Location.XD, Location.X1));
        permutations.add(Arguments.of(Location.XD, Location.HUGE));
        return permutations.stream();
    }

    enum Location {
        X1,
        XD,
        HUGE
    }
}
