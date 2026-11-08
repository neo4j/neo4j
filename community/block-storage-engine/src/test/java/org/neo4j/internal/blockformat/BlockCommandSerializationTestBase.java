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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.neo4j.internal.blockformat.BlockCommand.Mode;
import static org.neo4j.internal.blockformat.BlockFormatVersion.UNKNOWN;
import static org.neo4j.values.storable.RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.values.storable.ValueCategory;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.VectorValue;
import org.neo4j.wal.InMemoryClosableChannel;
import org.neo4j.wal.entry.LogFormat;

@EphemeralPageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
public abstract class BlockCommandSerializationTestBase {
    private static final int BUFFER_SIZE = (int) ByteUnit.mebiBytes(2);

    private MemoryTracker memoryTracker;
    private RandomValues.Configuration configuration;

    @Inject
    private RandomSupport random;

    @BeforeEach
    void setUp() {
        memoryTracker = new LocalMemoryTracker();
        configuration = selectStorageEngineDependentConfigurationBuilder(
                        new BlockStorageEngineFactory(),
                        getBlockCommandSerialization().kernelVersion())
                .build();
        random.withConfiguration(configuration);
        random.reset();
    }

    @AfterEach
    void tearDown() {
        assertThat(memoryTracker.estimatedHeapMemory()).isGreaterThan(0);
    }

    protected abstract BlockFormatVersion getBlockFormatVersion();

    protected abstract BlockCommandSerialization getBlockCommandSerialization();

    private boolean includeVectors() {
        return configuration.includeVectorTypes();
    }

    @Test
    void shouldReadAndWriteNodeCreateCommand() throws IOException {
        var command = randomNodeCreateCommand();
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteNodeCreateCommandWithZeroes() throws IOException {
        // Node with id 0
        var command = new NodeCommand(getBlockCommandSerialization(), 0L, Mode.CREATE, memoryTracker);
        command.setX1(null, randomX1Data());
        // XD with id 0
        command.setXD(null, dynamicRecordWithRandomData(0));
        // Big record with id 0
        command.createdBigValueRecord(
                new BigPropertyValueRecord(0, 1, UNKNOWN.versionByte, BlockByteBuffer.wrap(randomBytes(10, 300))));
        if (includeVectors()) {
            // Vector record with id 0
            command.createdVectorValueRecord(generateRandomVectorRecord(0, 0, EntityType.NODE, UNKNOWN));
        }
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteVectorStoreCreateCommand() throws IOException {
        final var storeIdType = randomVectorStoreIdType();
        assertReadEqualsWritten(new BlockCommand.VectorStoreCreateCommand(
                getBlockCommandSerialization(), storeIdType.coordinate(), storeIdType.dimensions()));
    }

    @Test
    void shouldReadAndWriteNodeUpdateCommand() throws IOException {
        var command = randomNodeUpdateCommand();
        assertReadEqualsWritten(command);
    }

    /**
     * Existing tests round-trip random NodeCommand byte payloads and assert byte-level
     * equality of the deserialized command. This goes a level deeper: encode REAL
     * LabelsFormat-encoded labels into x1 and indexData.labelsBefore, round-trip the
     * whole NodeCommand, then PARSE the labels back from the deserialized x1 and
     * labelsBefore and assert they reproduce the original int[] exactly. If any code
     * path in the serializer/deserializer were to leave trailing/padded bytes (or to
     * resize the byte[]), the reader would over-count labels and the result would be incorrect.
     */
    @Test
    void parseableLabelsInX1AndIndexDataShouldRoundTripThroughSerialization() throws IOException {
        // given
        int count = random.nextInt(1, 20);
        int strideMax = random.among(new int[] {2, 5, 50, 1_000, 100_000});
        int[] labels = generateSortedLabels(count, 1, strideMax);

        // when
        byte[] labelsPayload = encodeLabelsPayload(labels);
        byte[] x1Bytes = buildX1WithLabels(labelsPayload);
        var command = new NodeCommand(
                getBlockCommandSerialization(), random.nextLong(0, 1_000_000), Mode.UPDATE, memoryTracker);
        command.setX1(null, x1Bytes);
        command.setLabelsChanged();

        var indexData = new NodeCommand.IndexData();
        indexData.labelsBefore = labelsPayload.clone();
        command.setIndexData(indexData);

        var deserialized = (NodeCommand) writeAndReadCommand(command, BUFFER_SIZE);

        // then
        int[] x1Labels = parseLabelsFromX1(deserialized.x1);
        assertThat(x1Labels)
                .as("x1 labels mismatch (input=%s, x1Bytes.length=%d)", Arrays.toString(labels), x1Bytes.length)
                .containsExactly(labels);

        int[] indexLabels = new LabelsFormat.Reader().labels(deserialized.indexData.labelsBefore);
        assertThat(indexLabels)
                .as(
                        "indexData labels mismatch (input=%s, payloadLen=%d)",
                        Arrays.toString(labels), labelsPayload.length)
                .containsExactly(labels);
    }

    @Test
    void shouldReadAndWriteNodeDeleteCommand() throws IOException {
        var command = randomNodeDeleteCommand();
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteRelationshipsCreateCommandWithZeroes() throws IOException {
        // Node with id 0
        var command = new RelationshipsCommand(getBlockCommandSerialization(), 0L, Mode.CREATE, memoryTracker);
        command.setX1(null, randomX1Data());
        // XD with id 0
        command.setXD(null, dynamicRecordWithRandomData(0));
        // Big record with id 0
        command.createdBigValueRecord(
                new BigPropertyValueRecord(0, 1, UNKNOWN.versionByte, BlockByteBuffer.wrap(randomBytes(10, 300))));
        if (includeVectors()) {
            // Vector record with id 0
            command.createdVectorValueRecord(generateRandomVectorRecord(0, 0, EntityType.NODE, UNKNOWN));
        }
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteRelationshipsUpdateCommandWithZeroes() throws IOException {
        // Node with id 0
        var command = new RelationshipsCommand(getBlockCommandSerialization(), 0L, Mode.UPDATE, memoryTracker);
        command.setX1(randomX1Data(), randomX1Data());
        // XD with id 0 (both delete and add, not really valid..)
        command.setXD(dynamicRecordWithRandomData(0), dynamicRecordWithRandomData(0));
        // Big record with id 0, a bit weird to create and delete with same id...
        command.createdBigValueRecord(
                new BigPropertyValueRecord(0, 1, UNKNOWN.versionByte, BlockByteBuffer.wrap(randomBytes(10, 300))));
        command.deletedBigValueRecord(new BigPropertyValueRecord(
                0, 1, getBlockFormatVersion().versionByte, BlockByteBuffer.wrap(randomBytes(10, 300))));
        if (includeVectors()) {
            // Vector record with id 0
            command.createdVectorValueRecord(generateRandomVectorRecord(0, 0, EntityType.NODE, UNKNOWN));
            command.deletedVectorValueRecord(
                    generateRandomVectorRecord(0, 0, EntityType.NODE, getBlockFormatVersion()));
        }
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteRelationshipsDeleteCommandWithZeroes() throws IOException {
        // Node with id 0
        var command = new RelationshipsCommand(getBlockCommandSerialization(), 0L, Mode.DELETE, memoryTracker);
        // XD with id 0
        command.setX1(randomX1Data(), null);
        command.setXD(dynamicRecordWithRandomData(0), null);
        // Big record with id 0
        command.deletedBigValueRecord(new BigPropertyValueRecord(
                0, 1, getBlockFormatVersion().versionByte, BlockByteBuffer.wrap(randomBytes(10, 300))));
        if (includeVectors()) {
            // Vector record with id 0
            command.deletedVectorValueRecord(
                    generateRandomVectorRecord(0, 0, EntityType.NODE, getBlockFormatVersion()));
        }
        assertReadEqualsWritten(command);
    }

    @Test
    void shouldReadAndWriteDenseCreateCommand() throws IOException {
        assertReadEqualsWritten(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.CREATE)));
    }

    @Test
    void shouldReadAndWriteDenseUpdateCommand() throws IOException {
        assertReadEqualsWritten(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.UPDATE)));
    }

    @Test
    void shouldReadAndWriteDenseDeleteCommand() throws IOException {
        assertReadEqualsWritten(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.DELETE)));
    }

    @Test
    void shouldReadAndWriteGhostWrite() throws IOException {
        for (long pageId : new long[] {0, 0xFFFF, 0xFFFF_FFFFL, Long.MAX_VALUE}) {
            assertReadEqualsWritten(new BlockCommand.GhostWrite(getBlockCommandSerialization(), pageId));
        }
    }

    @Test
    void shouldReadAndWriteSparseCreateCommand() throws IOException {
        assertReadEqualsWritten(applyRandomSparseData(randomEmptyRelationshipsCommand(Mode.CREATE)));
    }

    @Test
    void shouldReadAndWriteSparseUpdateCommand() throws IOException {
        assertReadEqualsWritten(applyRandomSparseData(randomEmptyRelationshipsCommand(Mode.UPDATE)));
    }

    @Test
    void shouldReadAndWriteSparseDeleteCommand() throws IOException {
        assertReadEqualsWritten(applyRandomSparseData(randomEmptyRelationshipsCommand(Mode.DELETE)));
    }

    @Test
    void shouldReadAndWriteSparseAndDenseCreateCommand() throws IOException {
        assertReadEqualsWritten(
                applyRandomSparseData(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.CREATE))));
    }

    @Test
    void shouldReadAndWriteSparseAndDenseUpdateCommand() throws IOException {
        assertReadEqualsWritten(
                applyRandomSparseData(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.UPDATE))));
    }

    @Test
    void shouldReadAndWriteSparseAndDenseDeleteCommand() throws IOException {
        assertReadEqualsWritten(
                applyRandomSparseData(applyRandomDenseData(randomEmptyRelationshipsCommand(Mode.DELETE))));
    }

    @Test
    void shouldReadAndWritePropertyKeyToken() throws Exception {
        shouldReadAndWriteToken(BlockCommand.PropertyKeyToken.class);
    }

    @Test
    void shouldReadAndWriteLabelToken() throws Exception {
        shouldReadAndWriteToken(BlockCommand.LabelToken.class);
    }

    @Test
    void shouldReadAndWriteRelationshipTypeToken() throws Exception {
        shouldReadAndWriteToken(BlockCommand.RelationshipTypeToken.class);
    }

    @Test
    void shouldReadAndWriteSchema() throws IOException {
        assertReadEqualsWritten(generateRandomSchemaCommand());
    }

    @Test
    void shouldReadAndWriteNodeCount() throws IOException {
        assertReadEqualsWritten(generateRandomNodeCountCommand());
    }

    @Test
    void shouldReadAndWriteRelationshipCount() throws IOException {
        assertReadEqualsWritten(generateRandomRelationshipCountCommand());
    }

    @Test
    void shouldReadAndWriteUpgrade() throws IOException {
        assertReadEqualsWritten(generateRandomUpgradeCommand());
    }

    @Test
    void shouldWriteAndReadMultipleCommands() throws IOException {
        // given
        int numCommands = random.nextInt(2, 30);
        List<BlockCommand> commands = generateRandomCommands(numCommands);

        // when
        InMemoryClosableChannel channel = new InMemoryClosableChannel(BUFFER_SIZE * numCommands);
        for (BlockCommand command : commands) {
            command.serialize(channel);
        }

        // then
        for (BlockCommand command : commands) {
            BlockCommand readCommand = readCommand(command.kernelVersion(), channel);
            // NOTE: We use assertThat(EXPR).isTrue() to avoid that the assertion calls `command.toString()` at failure.
            assertThat(commandsEqual(command, readCommand))
                    .as("Expected readCommand to equal command")
                    .isTrue();
        }

        assertThatThrownBy(
                        () -> readCommand(getBlockCommandSerialization().kernelVersion(), channel),
                        "reading more commands than there are")
                .isInstanceOf(ReadPastEndException.class);
    }

    @Test
    void shouldReadEmptyUpdateNodeCommandCorrectly() throws IOException {
        // given
        NodeCommand command = new NodeCommand(getBlockCommandSerialization(), 0L, Mode.UPDATE, memoryTracker);

        // when
        InMemoryClosableChannel channel = new InMemoryClosableChannel(BUFFER_SIZE);
        command.serialize(channel);

        // then
        BlockCommand readCommand = readCommand(getBlockCommandSerialization().kernelVersion(), channel);
        assertThat(readCommand).isEqualTo(command);
    }

    @Test
    void shouldReadEmptyUpdateRelationshipsCommandCorrectly() throws IOException {
        // given
        RelationshipsCommand command =
                new RelationshipsCommand(getBlockCommandSerialization(), 0L, Mode.UPDATE, memoryTracker);

        // when
        InMemoryClosableChannel channel = new InMemoryClosableChannel(BUFFER_SIZE);
        command.serialize(channel);

        // then
        BlockCommand readCommand = readCommand(getBlockCommandSerialization().kernelVersion(), channel);
        assertThat(readCommand).isEqualTo(command);
    }

    <T extends BlockCommand.Token> void shouldReadAndWriteToken(Class<T> cls) throws Exception {
        assertReadEqualsWritten(generateRandomTokenCommand(cls), 200);
    }

    void assertReadEqualsWritten(BlockCommand command) throws IOException {
        assertReadEqualsWritten(command, BUFFER_SIZE);
    }

    void assertReadEqualsWritten(BlockCommand command, int bufferSize) throws IOException {
        var firstRoundReadCommand = writeAndReadCommand(command, bufferSize);
        // NOTE: We use assertThat(EXPR).isTrue() to avoid that the assertion calls `command.toString()` at failure.
        assertThat(commandsEqual(command, firstRoundReadCommand))
                .as("Expected firstRoundReadCommand to equal commands")
                .isTrue();
        var secondRoundReadCommand = writeAndReadCommand(firstRoundReadCommand, bufferSize);
        assertThat(commandsEqual(command, secondRoundReadCommand))
                .as("Expected secondRoundReadCommand to equal commands")
                .isTrue();
    }

    protected boolean commandsEqual(BlockCommand expected, BlockCommand actual) {
        return actual.equals(expected);
    }

    private BlockCommand writeAndReadCommand(BlockCommand command, int bufferSize) throws IOException {
        InMemoryClosableChannel channel = new InMemoryClosableChannel(bufferSize);
        command.serialize(channel);
        int writePos = channel.writerPosition();
        BlockCommand readCommand = readCommand(command.kernelVersion(), channel);
        assertThat(channel.readerPosition()).isEqualTo(writePos);
        return readCommand;
    }

    private List<BlockCommand> generateRandomCommands(int numCommands) {
        List<BlockCommand> commands = new ArrayList<>();
        while (commands.size() < numCommands) {
            commands.add(randomCommand());
        }
        return commands;
    }

    private BlockCommand randomCommand() {
        int command = random.nextInt(9);
        return switch (command) {
            case 0 -> generateRandomNodeCommand();
            case 1 -> generateRandomRelationshipsCommand();
            case 2 -> generateRandomTokenCommand(BlockCommand.LabelToken.class);
            case 3 -> generateRandomTokenCommand(BlockCommand.RelationshipTypeToken.class);
            case 4 -> generateRandomTokenCommand(BlockCommand.PropertyKeyToken.class);
            case 5 -> generateRandomSchemaCommand();
            case 6 -> generateRandomNodeCountCommand();
            case 7 -> generateRandomRelationshipCountCommand();
            case 8 -> generateRandomGhostWriteCommand();
            default -> throw new IllegalArgumentException(String.valueOf(command));
        };
    }

    private int randomTokenId(Class<? extends StorageCommand.TokenCommand> tokenCommandClass) {
        return random.nextInt(maxTokenId(tokenCommandClass));
    }

    private int maxTokenId(Class<? extends StorageCommand.TokenCommand> tokenCommandClass) {
        if (tokenCommandClass == BlockCommand.LabelToken.class) {
            return BlockLimitations.MAX_LABEL_TOKEN_ID;
        } else if (tokenCommandClass == BlockCommand.RelationshipTypeToken.class) {
            return BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID;
        } else if (tokenCommandClass == BlockCommand.PropertyKeyToken.class) {
            return BlockLimitations.MAX_PROPERTY_KEY_TOKEN_ID;
        } else {
            throw new IllegalArgumentException(tokenCommandClass.toString());
        }
    }

    private int[] randomSortedTokenIds(Class<? extends StorageCommand.TokenCommand> tokenCommandClass, int count) {
        return random.ints(count, 0, maxTokenId(tokenCommandClass)).sorted().toArray();
    }

    private int randomCountTokenId(Class<? extends StorageCommand.TokenCommand> tokenCommandClass) {
        return random.nextBoolean() ? randomTokenId(tokenCommandClass) : TokenConstants.NO_TOKEN;
    }

    private byte[] randomX1Data() {
        int maxSize = Stores.DEFAULT_RECORD_SIZES.nodeRecordUnitSize() - X1Record.HEADER_SIZE;
        int size = random.nextInt(maxSize);
        byte[] data = new byte[size];
        random.nextBytes(data);
        return data;
    }

    private BlockCommand readCommand(KernelVersion kernelVersion, InMemoryClosableChannel channel) throws IOException {
        StorageCommand readCommand =
                BlockCommandReaderFactory.INSTANCE.get(kernelVersion).read(channel, memoryTracker);
        assertThat(readCommand).isInstanceOf(BlockCommand.class);
        return (BlockCommand) readCommand;
    }

    private long randomLargeId() {
        return random.nextLong(0xFFFF_FFFFFFFFL);
    }

    NodeCommand.IndexData randomNodeIndexData() {
        var indexData = new NodeCommand.IndexData();
        if (random.nextBoolean()) {
            indexData.valuesBefore = random.nextBytes(new byte[random.nextInt(5, 1_000)]);
        }
        if (random.nextBoolean()) {
            indexData.labelsBefore = random.nextBytes(new byte[random.nextInt(5, 1_000)]);
        }
        if (random.nextBoolean()) {
            indexData.unchangedProperties = random.ints(
                            random.nextInt(1, 100), 0, BlockLimitations.MAX_PROPERTY_KEY_TOKEN_ID)
                    .toArray();
            Arrays.sort(indexData.unchangedProperties);
        }
        return indexData;
    }

    void addRandomDeletesToIndexData(RelationshipsCommand.IndexData indexData, int num) {
        int type = random.nextInt(1_000);
        var otherNodeId = 0L;
        var relationshipId = randomLargeId();
        while (num-- > 0) {
            // Switch type or continue with current?
            if (random.nextBoolean()) {
                type += random.nextInt(1, 100);
                otherNodeId = randomLargeId();
                relationshipId = randomLargeId();
            } else {
                // Switch node?
                if (random.nextBoolean()) {
                    otherNodeId += random.nextInt(100);
                    relationshipId = randomLargeId();
                } else {
                    // Same node, relationship id must increase
                    relationshipId += random.nextInt(1, 100);
                }
            }
            indexData.deleted(type, otherNodeId, relationshipId, random.nextBytes(new byte[random.nextInt(5, 1_000)]));
        }
    }

    RelationshipsCommand.IndexData randomSparseIndexData(Mode nodeMode) {
        var indexData = new RelationshipsCommand.IndexData();
        int num = random.nextInt(1, 25);
        switch (nodeMode) {
            case CREATE -> {
                int index = random.nextInt(2);
                while (num-- > 0) {
                    index += random.nextInt(1, 4);
                    // Only makes sense to track index, no before values or unchanged keys
                    indexData.updated(index, null, null);
                }
            }
            case DELETE -> addRandomDeletesToIndexData(indexData, num);
            case UPDATE -> {
                // Creates, updates and deletes are allowed
                if (random.nextBoolean()) {
                    int numDeletes = random.nextInt(num + 1);
                    addRandomDeletesToIndexData(indexData, numDeletes);
                    num -= numDeletes;
                }
                int index = random.nextInt(2);
                while (num-- > 0) {
                    index += random.nextInt(1, 4);
                    int[] unchangedKeys = random.nextBoolean() ? randomUnchangedKeys() : null;
                    byte[] beforeValues =
                            random.nextBoolean() ? random.nextBytes(new byte[random.nextInt(4, 1_300)]) : null;
                    indexData.updated(index, beforeValues, unchangedKeys);
                }
            }
            default -> throw new IllegalArgumentException("Unknown mode");
        }
        return indexData;
    }

    private NodeCommand randomNodeCreateCommand() {
        var nodeId = randomLargeId();
        var command = new NodeCommand(getBlockCommandSerialization(), nodeId, Mode.CREATE, memoryTracker);
        command.setX1(null, randomX1Data());
        // Huge properties
        if (random.nextBoolean()) {
            command.hasHugeProperties = true;
            var numHugeProperties = random.nextInt(1, 5);
            for (int i = 0, key = random.nextInt(100); i < numHugeProperties; i++, key += random.nextInt(1, 100)) {
                var beforeValue = random.nextBoolean() ? randomBytes(5, 20) : null;
                var afterValue = random.nextBoolean() ? randomBytes(5, 20) : null;
                command.addHugeNodeProperty(key, beforeValue, afterValue);
            }
        }
        // Huge labels
        if (random.nextBoolean()) {
            command.hasHugeLabels = true;
            command.addHugeLabels(randomSortedTokenIds(BlockCommand.LabelToken.class, random.nextInt(1, 20)));
        }
        // With/without XD
        if (random.nextBoolean()) {
            command.setXD(null, dynamicRecordWithRandomData(randomLargeId()));
        }
        // With/without created big records
        if (random.nextBoolean()) {
            var bigRecords = generateListOfRandomBigRecords(UNKNOWN);
            for (var record : bigRecords) {
                command.createdBigValueRecord(record);
            }
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            var vectorRecords = generateListOfRandomVectorRecords(UNKNOWN);
            for (var record : vectorRecords) {
                command.createdVectorValueRecord(record);
            }
        }
        return command;
    }

    private NodeCommand randomNodeDeleteCommand() {
        var nodeId = randomLargeId();
        var command = new NodeCommand(getBlockCommandSerialization(), nodeId, Mode.DELETE, memoryTracker);
        command.setX1(randomX1Data(), null);
        // Huge
        if (random.nextBoolean()) {
            command.hadHugeProperties = true;
            var numHugeProperties = random.nextInt(1, 5);
            var stride = random.nextInt(1, 100);
            for (int i = 0; i < numHugeProperties; i++) {
                command.addHugeNodeProperty(stride * i, randomBytes(5, 20), null);
            }
        }
        // Huge labels
        if (random.nextBoolean()) {
            command.hadHugeLabels = true;
            command.removeHugeLabels(randomSortedTokenIds(BlockCommand.LabelToken.class, random.nextInt(1, 20)));
        }
        // With/without previous XD
        if (random.nextBoolean()) {
            command.setXD(dynamicRecordWithRandomData(randomLargeId()), null);
        }
        // With/without big records to delete
        if (random.nextBoolean()) {
            var bigRecords = generateListOfRandomBigRecords(getBlockFormatVersion());
            for (var record : bigRecords) {
                command.deletedBigValueRecord(record);
            }
        }
        // With/without vector records to delete
        if (random.nextBoolean()) {
            var vectorRecords = generateListOfRandomVectorRecords(getBlockFormatVersion());
            for (var record : vectorRecords) {
                command.deletedVectorValueRecord(record);
            }
        }
        // With/without index data
        if (random.nextBoolean()) {
            command.setIndexData(randomNodeIndexData());
        }
        return command;
    }

    private NodeCommand randomNodeUpdateCommand() {
        var command = new NodeCommand(getBlockCommandSerialization(), randomLargeId(), Mode.UPDATE, memoryTracker);
        var updateX1 = random.nextBoolean();
        // With/without X1
        if (updateX1) {
            command.setX1(randomX1Data(), randomX1Data());
        }
        // Huge
        if (random.nextBoolean()) {
            command.hadHugeProperties = random.nextBoolean();
            command.hasHugeProperties = true;
            var numHugeProperties = random.nextInt(1, 5);
            var stride = random.nextInt(1, 100);
            for (int i = 0; i < numHugeProperties; i++) {
                var beforeValue = random.nextBoolean() ? randomBytes(5, 20) : null;
                var afterValue = random.nextBoolean() ? randomBytes(5, 20) : null;
                command.addHugeNodeProperty(stride * i, beforeValue, afterValue);
            }
        }
        // Huge labels
        if (random.nextBoolean()) {
            command.hadHugeLabels = random.nextBoolean();
            command.hasHugeLabels = true;
            command.addHugeLabels(randomSortedTokenIds(BlockCommand.LabelToken.class, random.nextInt(1, 20)));
            command.removeHugeLabels(randomSortedTokenIds(BlockCommand.LabelToken.class, random.nextInt(1, 20)));
        }
        // With/without XD
        if (!updateX1 || random.nextBoolean()) {
            if (random.nextBoolean()) {
                // No previous usage of XD
                command.setXD(null, dynamicRecordWithRandomData(randomLargeId()));
            } else {
                // Replacing previous XD with either new record or reusing existing
                var xdId = randomLargeId();
                var oldXd = random.nextBoolean()
                        ? null
                        : dynamicRecordWithRandomData(random.nextBoolean() ? xdId : randomLargeId());
                command.setXD(oldXd, dynamicRecordWithRandomData(xdId));
            }
        } else {
            // With/without unchanged XD
            if (random.nextBoolean()) {
                command.setXDUnchanged(randomLargeId());
            }
        }
        // With/without created big records
        if (random.nextBoolean()) {
            var bigRecords = generateListOfRandomBigRecords(UNKNOWN);
            for (var record : bigRecords) {
                command.createdBigValueRecord(record);
            }
        }
        // With/without big records to delete
        if (random.nextBoolean()) {
            var bigRecords = generateListOfRandomBigRecords(getBlockFormatVersion());
            for (var record : bigRecords) {
                command.deletedBigValueRecord(record);
            }
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            var vectorRecords = generateListOfRandomVectorRecords(UNKNOWN);
            for (var record : vectorRecords) {
                command.createdVectorValueRecord(record);
            }
        }
        // With/without vector records to delete
        if (random.nextBoolean()) {
            var vectorRecords = generateListOfRandomVectorRecords(getBlockFormatVersion());
            for (var record : vectorRecords) {
                command.deletedVectorValueRecord(record);
            }
        }
        // With/without index data
        if (random.nextBoolean()) {
            command.setIndexData(randomNodeIndexData());
        }
        // Need to set at least one of these
        var propertiesChanged = random.nextBoolean();
        if (propertiesChanged) {
            command.setPropertiesChanged();
        }
        if (!propertiesChanged || random.nextBoolean()) {
            command.setLabelsChanged();
        }
        return command;
    }

    private NodeCommand generateRandomNodeCommand() {
        return switch (random.among(Mode.values())) {
            case CREATE -> randomNodeCreateCommand();
            case UPDATE -> randomNodeUpdateCommand();
            case DELETE -> randomNodeDeleteCommand();
        };
    }

    private RelationshipsCommand generateRandomRelationshipsCommand() {
        var command = randomEmptyRelationshipsCommand(random.among(Mode.values()));
        if (random.nextBoolean()) {
            applyRandomSparseData(command);
        }
        if (!command.hasSparseChanges() || random.nextBoolean()) {
            applyRandomDenseData(command);
        }
        return command;
    }

    private HeapTrackingIntArrayList randomRelationshipTypes() {
        int num = random.nextInt(1, 10);
        MutableIntSet unique = IntSets.mutable.empty();
        for (int i = 0; i < num; i++) {
            unique.add(random.nextInt(1_000));
        }
        int[] sorted = unique.toSortedArray();
        HeapTrackingIntArrayList result = HeapTrackingIntArrayList.newIntArrayList(memoryTracker);
        result.addAll(sorted);
        return result;
    }

    private RelationshipsCommand randomEmptyRelationshipsCommand(Mode mode) {
        return new RelationshipsCommand(getBlockCommandSerialization(), randomLargeId(), mode, memoryTracker);
    }

    private RelationshipsCommand applyRandomSparseData(RelationshipsCommand command) {
        return switch (command.mode) {
            case CREATE -> applyRandomSparseCreateData(command);
            case UPDATE -> applyRandomSparseUpdateData(command);
            case DELETE -> applyRandomSparseDeleteData(command);
        };
    }

    private RelationshipsCommand applyRandomSparseCreateData(RelationshipsCommand command) {
        // X1 is required upon creation
        command.setX1(null, randomRelationshipData());
        // XD is optional
        if (random.nextBoolean()) {
            // Before value should always be null upon creation
            command.setXD(null, dynamicRecordWithRandomData(randomLargeId()));
        }
        // Some mapped relationship ids?
        if (random.nextBoolean()) {
            command.createdSparseIdMaps = randomCreatedSparseIdMaps();
        }
        // Types can only be created, ok to have no groups but in that case x1 should probably be
        // empty (which is not that uncommon when nodes are created).
        command.createdSparseOutgoingTypes = randomRelationshipTypes();
        // Index data is optional
        if (random.nextBoolean()) {
            command.sparseIndexData = randomSparseIndexData(Mode.CREATE);
        }
        // With/without created big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(UNKNOWN).forEach(command::createdBigValueRecord);
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(UNKNOWN).forEach(command::createdVectorValueRecord);
        }
        return command;
    }

    private RelationshipsCommand applyRandomSparseUpdateData(RelationshipsCommand command) {
        // At least on of x1/xd should be updated
        var updateX1 = random.nextBoolean();
        if (updateX1) {
            command.setX1(randomX1Data(), randomRelationshipData());
        }
        if (!updateX1 || random.nextBoolean()) {
            // Might be a before value
            command.setXD(
                    random.nextBoolean() ? dynamicRecordWithRandomData(randomLargeId()) : null,
                    dynamicRecordWithRandomData(randomLargeId()));
        } else {
            // With/without unchanged XD
            if (random.nextBoolean()) {
                command.setXDUnchanged(randomLargeId());
            }
        }
        // Some mapped relationship ids?
        if (random.nextBoolean()) {
            command.createdSparseIdMaps = randomCreatedSparseIdMaps();
        }
        // Groups/types can have been added and/or deleted
        if (random.nextBoolean()) {
            command.createdSparseOutgoingTypes = randomRelationshipTypes();
        }
        if (random.nextBoolean()) {
            command.deletedSparseOutgoingTypes = randomRelationshipTypes();
        }
        // Index data is optional
        if (random.nextBoolean()) {
            command.setIndexData(randomSparseIndexData(Mode.UPDATE));
        }
        // With/without created big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(UNKNOWN).forEach(command::createdBigValueRecord);
        }
        // With/without deleted big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(getBlockFormatVersion()).forEach(command::deletedBigValueRecord);
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(UNKNOWN).forEach(command::createdVectorValueRecord);
        }
        // With/without deleted vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(getBlockFormatVersion()).forEach(command::deletedVectorValueRecord);
        }

        return command;
    }

    private RelationshipsCommand applyRandomSparseDeleteData(RelationshipsCommand command) {
        command.setX1(randomX1Data(), null);
        if (random.nextBoolean()) {
            command.setXD(dynamicRecordWithRandomData(randomLargeId()), null);
        }
        // Some deleted mapped relationship ids
        if (random.nextBoolean()) {
            command.deletedSparseIdMaps = randomDeletedSparseIdMaps();
        }
        if (random.nextBoolean()) {
            command.deletedSparseOutgoingTypes = randomRelationshipTypes();
        }
        if (random.nextBoolean()) {
            command.setIndexData(randomSparseIndexData(Mode.DELETE));
        }
        // With/without deleted big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(getBlockFormatVersion()).forEach(command::deletedBigValueRecord);
        }
        // With/without deleted vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(getBlockFormatVersion()).forEach(command::deletedVectorValueRecord);
        }
        return command;
    }

    private RelationshipsCommand applyRandomDenseData(RelationshipsCommand command) {
        return switch (command.mode) {
            case CREATE -> applyRandomDenseCreateData(command);
            case UPDATE -> applyRandomDenseUpdateData(command);
            case DELETE -> applyRandomDenseDeleteData(command);
        };
    }

    private RelationshipsCommand applyRandomDenseCreateData(RelationshipsCommand command) {
        // Need X1 when creating dense
        command.setX1(null, randomRelationshipData());
        command.denseEdge = true;
        addRandomDenseRelationships(command);
        // With/without created big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(UNKNOWN).forEach(command::createdBigValueRecord);
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(UNKNOWN).forEach(command::createdVectorValueRecord);
        }
        return command;
    }

    private RelationshipsCommand applyRandomDenseUpdateData(RelationshipsCommand command) {
        addRandomDenseRelationships(command);
        command.denseEdge = random.nextInt(5) == 3;
        // With/without created big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(UNKNOWN).forEach(command::createdBigValueRecord);
        }
        // With/without deleted big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(getBlockFormatVersion()).forEach(command::deletedBigValueRecord);
        }
        // With/without created vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(UNKNOWN).forEach(command::createdVectorValueRecord);
        }
        // With/without deleted vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(getBlockFormatVersion()).forEach(command::deletedVectorValueRecord);
        }
        return command;
    }

    private RelationshipsCommand applyRandomDenseDeleteData(RelationshipsCommand command) {
        command.denseEdge = true;
        addRandomDenseRelationships(command);
        // With/without deleted big records
        if (random.nextBoolean()) {
            generateListOfRandomBigRecords(getBlockFormatVersion()).forEach(command::deletedBigValueRecord);
        }
        // With/without deleted vector records
        if (random.nextBoolean()) {
            generateListOfRandomVectorRecords(getBlockFormatVersion()).forEach(command::deletedVectorValueRecord);
        }
        return command;
    }

    private void addRandomDenseRelationships(RelationshipsCommand command) {
        if (command.denseRelationships == null) {
            command.denseRelationships = HeapTrackingArrayList.newArrayList(memoryTracker);
        }
        int numTypes = random.intBetween(1, 5);
        var relationshipId = 0L;
        for (int i = 0; i < numTypes; i++) {
            // Types must be in order so make sure that we "randomize" them so.
            final int gap = 10000;
            int type = (i * gap) + random.nextInt(gap);
            int numRels = random.intBetween(1, 10);
            while (numRels-- > 0) {
                relationshipId++;
                var indexData = random.nextBoolean() ? randomDenseIndexData() : null;
                // Relationships can be created, updated or deleted when updating node
                var mode = command.mode == Mode.DELETE
                        ? Mode.DELETE
                        : (command.mode == Mode.CREATE ? Mode.CREATE : random.among(Mode.values()));
                var propertiesOffloaded = random.nextBoolean();
                var data = !propertiesOffloaded && random.nextBoolean() ? randomDenseRelationshipData() : null;
                byte[] beforeData = null;
                boolean beforePropertiesOffloaded = false;
                if (mode == Mode.UPDATE && random.nextBoolean()) {
                    beforePropertiesOffloaded = random.nextBoolean();
                    beforeData = !beforePropertiesOffloaded && random.nextBoolean()
                            ? randomDenseRelationshipData()
                            : new byte[0];
                }
                command.denseRelationships.add(new RelationshipsCommand.DenseRelationship(
                        type,
                        randomLargeId(),
                        relationshipId,
                        random.nextBoolean(),
                        mode,
                        data,
                        propertiesOffloaded,
                        beforeData,
                        beforePropertiesOffloaded,
                        indexData));
            }
        }
    }

    private int[] randomUnchangedKeys() {
        // Must be sorted and unique
        return IntStream.generate(() -> random.nextInt(1_000_000))
                .distinct()
                .limit(random.nextInt(1, 10))
                .sorted()
                .toArray();
    }

    private RelationshipsCommand.DenseRelationship.IndexData randomDenseIndexData() {
        int[] unchangedKeys = random.nextBoolean() ? randomUnchangedKeys() : null;
        byte[] beforeValues = null;
        // One of the values must be non null
        if (unchangedKeys == null || random.nextBoolean()) {
            beforeValues = randomRelationshipData();
        }
        return new RelationshipsCommand.DenseRelationship.IndexData(beforeValues, unchangedKeys);
    }

    private byte[] randomBytes(int min, int max) {
        byte[] data = new byte[random.nextInt(min, max)];
        random.nextBytes(data);
        return data;
    }

    private BigPropertyValueRecord generateRandomBigRecord(BlockFormatVersion version) {
        var buffer = BlockByteBuffer.wrap(randomBytes(20, 400));
        return new BigPropertyValueRecord(randomLargeId(), random.nextInt(128) + 1, version.versionByte, buffer);
    }

    private List<BigPropertyValueRecord> generateListOfRandomBigRecords(BlockFormatVersion version) {
        List<BigPropertyValueRecord> records = new ArrayList<>();
        int numRecords = random.intBetween(1, 30);
        for (int i = 0; i < numRecords; i++) {
            records.add(generateRandomBigRecord(version));
        }
        return records;
    }

    private VectorStoreIdType randomVectorStoreIdType() {
        ValueType valueType = random.among((List<ValueType>) configuration
                .allowedTypes()
                .select(t -> t.valueGroup.category() == ValueCategory.VECTOR)
                .toList());
        VectorValue vectorValue = (VectorValue) random.nextValue(valueType);
        return new VectorStoreIdType(vectorValue.coordinateType(), vectorValue.dimensions());
    }

    private VectorPropertyValueRecord generateRandomVectorRecord(BlockFormatVersion version) {
        return generateRandomVectorRecord(
                randomLargeId(), randomLargeId(), random.among(EntityType.NODE, EntityType.RELATIONSHIP), version);
    }

    private VectorPropertyValueRecord generateRandomVectorRecord(
            long id, long ownerId, EntityType type, BlockFormatVersion version) {
        var idType = randomVectorStoreIdType();
        var numBytes =
                switch (idType.coordinate()) {
                            case INTEGER8 -> Byte.BYTES;
                            case INTEGER16 -> Short.BYTES;
                            case INTEGER32 -> Integer.BYTES;
                            case INTEGER64 -> Long.BYTES;
                            case FLOAT16, BFLOAT16 -> Short.BYTES;
                            case FLOAT32 -> Float.BYTES;
                            case FLOAT64 -> Double.BYTES;
                        }
                        * idType.dimensions();
        byte[] bytes = new byte[numBytes];
        random.nextBytes(bytes);
        var data = BlockByteBuffer.wrap(bytes);
        return new VectorPropertyValueRecord(new VectorRecordId(idType, id), ownerId, type, version.versionByte, data);
    }

    private List<VectorPropertyValueRecord> generateListOfRandomVectorRecords(BlockFormatVersion version) {
        if (!includeVectors()) {
            return List.of();
        }
        List<VectorPropertyValueRecord> records = new ArrayList<>();
        int numRecords = random.intBetween(1, 30);
        for (int i = 0; i < numRecords; i++) {
            records.add(generateRandomVectorRecord(version));
        }
        return records;
    }

    private <T extends BlockCommand.Token> T generateRandomTokenCommand(Class<T> cls) {
        try {
            NamedToken token = new NamedToken(random.nextAlphaNumericString(), randomTokenId(cls));
            return cls.getDeclaredConstructor(BlockCommandSerialization.class, NamedToken.class)
                    .newInstance(getBlockCommandSerialization(), token);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private BlockCommand.Schema generateRandomSchemaCommand() {
        final var randomSchema = new BlockRandomSchema();
        SchemaRule rule = randomSchema.nextSchemaRule();
        var mode = random.among(Mode.values());
        return new BlockCommand.Schema(getBlockCommandSerialization(), rule, mode);
    }

    private BlockCommand.NodeCount generateRandomNodeCountCommand() {
        return new BlockCommand.NodeCount(
                getBlockCommandSerialization(), randomCountTokenId(BlockCommand.LabelToken.class), randomCount());
    }

    private BlockCommand.RelationshipCount generateRandomRelationshipCountCommand() {
        return new BlockCommand.RelationshipCount(
                getBlockCommandSerialization(),
                randomCountTokenId(BlockCommand.LabelToken.class),
                randomCountTokenId(BlockCommand.RelationshipTypeToken.class),
                randomCountTokenId(BlockCommand.LabelToken.class),
                randomCount());
    }

    private BlockCommand.GhostWrite generateRandomGhostWriteCommand() {
        return new BlockCommand.GhostWrite(getBlockCommandSerialization(), randomLargeId());
    }

    private BlockCommand.UpgradeCommand generateRandomUpgradeCommand() {
        final var validKernelVersions = KernelVersion.VERSIONS.stream()
                .filter(v -> v.isAtLeast(KernelVersion.VERSION_BLOCKFORMAT_INTRODUCED))
                .toList();

        assumeThat(validKernelVersions)
                .as("require at least two versions: from and to")
                .hasSizeGreaterThanOrEqualTo(2);

        final var kernelVersions = random.ints(2, 0, validKernelVersions.size())
                .mapToObj(validKernelVersions::get)
                .sorted()
                .toList();

        var fromVersion = kernelVersions.get(0);
        var toVersion = kernelVersions.get(1);
        var serialization = BlockCommandReaderFactory.INSTANCE.get(fromVersion);
        var logFormat = LogFormat.fromKernelVersion(toVersion);
        // From
        if (fromVersion.isAtLeast(KernelVersion.VERSION_UPGRADE_CONTAINS_LOG_FORMAT)) {
            logFormat = random.among(LogFormat.values());
        }
        return new BlockCommand.UpgradeCommand(serialization, fromVersion, toVersion, logFormat);
    }

    private int randomCount() {
        int count;
        do {
            count = random.nextInt(-500, 500);
        } while (count == 0);
        return count;
    }

    private DynamicRecord dynamicRecordWithRandomData(long id) {
        byte[] data = new byte[random.nextInt(20, 2_000)];
        random.nextBytes(data);
        return new DynamicRecord(id, randomIdSize(), true, BlockByteBuffer.wrap(data));
    }

    private HeapTrackingArrayList<IdMap> randomCreatedSparseIdMaps() {
        var n = random.nextInt(10);
        var l = HeapTrackingArrayList.<IdMap>newArrayList(memoryTracker);
        while (n-- > 0) {
            var idMap = new IdMap(randomLargeId(), random.nextLong(1L << 48), random.nextInt(1 << 30));
            l.add(idMap);
        }
        return l;
    }

    private HeapTrackingLongArrayList randomDeletedSparseIdMaps() {
        var n = random.nextInt(20);
        var l = HeapTrackingLongArrayList.newLongArrayList(memoryTracker);
        while (n-- > 0) {
            l.add(randomLargeId());
        }
        return l;
    }

    private int randomIdSize() {
        return random.nextInt(1, 128);
    }

    private byte[] randomRelationshipData() {
        return random.nextBytes(new byte[random.nextInt(1, 50)]);
    }

    private byte[] randomDenseRelationshipData() {
        return random.nextBytes(
                new byte[random.nextInt(1, BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE + 1)]);
    }

    private static byte[] encodeLabelsPayload(int[] labels) {
        int size = LabelsFormat.calculateLabelsSize(labels);
        byte[] bytes = new byte[size];
        LabelsFormat.write(labels, BlockByteBuffer.wrap(bytes));
        return bytes;
    }

    private static byte[] buildX1WithLabels(byte[] labelsPayload) {
        int x1Size = NodeFormat.X1_NODE_DATA_HEADER_SIZE + labelsPayload.length;
        byte[] x1 = new byte[x1Size];
        BlockByteBuffer buf = BlockByteBuffer.wrap(x1);
        short header =
                NodeFormat.buildNodeX1DataHeader(labelsPayload.length, 0, false, false, labelsPayload.length > 0);
        NodeFormat.writeNodeX1DataHeader(buf, header);
        buf.put(labelsPayload);
        return x1;
    }

    private static int[] parseLabelsFromX1(byte[] x1) {
        BlockByteBuffer buf = BlockByteBuffer.wrap(x1);
        short header = NodeFormat.readNodeX1DataHeader(buf);
        int labelsSize = NodeFormat.nodeX1HeaderLabelsSize(header);
        if (labelsSize == 0) {
            return EMPTY_INT_ARRAY;
        }
        BlockByteBuffer labelsSlice = buf.slice(buf.position(), labelsSize);
        return new LabelsFormat.Reader().labels(labelsSlice);
    }

    private int[] generateSortedLabels(int count, int strideMin, int strideMax) {
        int[] labels = new int[count];
        int prev = 0;
        for (int i = 0; i < count; i++) {
            int stride = random.nextInt(strideMin, Math.max(strideMin + 1, strideMax));
            labels[i] = prev + stride;
            prev = labels[i];
        }
        return labels;
    }
}
