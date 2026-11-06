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
import static org.neo4j.token.api.TokenIdPrettyPrinter.label;
import static org.neo4j.token.api.TokenIdPrettyPrinter.relationshipType;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.util.Objects;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.indexcommand.TokenIndexUpdateCommand;
import org.neo4j.internal.blockformat.indexcommand.ValueIndexUpdateCommand;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.helpers.collection.ByteToEnum;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockType;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.enrichment.EnrichmentCommand;
import org.neo4j.string.Mask;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenType;
import org.neo4j.wal.entry.LogFormat;

public abstract class BlockCommand implements StorageCommand {
    protected static final int RECOVERY_LOCK_TYPE_NODE_XD = 0;
    protected static final int RECOVERY_LOCK_TYPE_RELATIONSHIPS_XD = 1;
    protected static final int RECOVERY_LOCK_TYPE_BIG_VALUE = 2;
    protected static final int RECOVERY_LOCK_TYPE_VECTOR_STORE = 3;
    protected static final int RECOVERY_LOCK_TYPE_VECTOR_VALUE = 4;
    // Used to prevent any schema rule changes at the same time as index updates
    protected static final int RECOVERY_LOCK_TYPE_SCHEMA_BOUNDARY = 5;
    protected static final int RECOVERY_LOCK_TYPE_ONTOLOGY = 6;
    static Mode[] MODES = Mode.values();

    protected final BlockCommandSerialization serialization;

    public BlockCommand(BlockCommandSerialization serialization) {
        this.serialization = serialization;
    }

    @Override
    public void serialize(WritableChannel channel) throws IOException {
        throw new UnsupportedEncodingException();
    }

    @Override
    public KernelVersion kernelVersion() {
        return serialization.kernelVersion();
    }

    public abstract boolean accept(Dispatcher applier) throws IOException;

    void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {}

    protected void takeSchemaBoundaryLockForRecovery(
            LockService.Client lockService, EntityType entityType, LockType lockType) {
        lockService.acquireCustomLock(RECOVERY_LOCK_TYPE_SCHEMA_BOUNDARY, entityType.ordinal(), lockType);
    }

    @Override
    public final String toString() {
        return toString(Mask.NO);
    }

    @Override
    public abstract String toString(Mask mask);

    public boolean equalsDisregatingFutureParts(Object other) {
        return equals(other);
    }

    public enum BlockCommandType {
        NODE_COMMAND((byte) 1),
        RELATIONSHIPS_COMMAND((byte) 2),
        VECTOR_STORE_CREATE_COMMAND((byte) 3),

        LABEL_TOKEN((byte) 10),
        RELATIONSHIP_TYPE_TOKEN((byte) 11),
        PROPERTY_KEY_TOKEN((byte) 12),
        SCHEMA((byte) 13),
        NODE_COUNT((byte) 14),
        RELATIONSHIP_COUNT((byte) 15),
        BLOCK_INDEX_UPDATE_COMMAND_TYPE((byte) 16),
        ONTOLOGY_COMMAND((byte) 17),
        GHOST_WRITE((byte) 18),

        BLOCK_ENRICHMENT_COMMAND(EnrichmentCommand.COMMAND_CODE), // type: 30

        UPGRADE_COMMAND(Byte.MAX_VALUE);

        final byte type;

        BlockCommandType(byte type) {
            this.type = type;
        }

        public byte type() {
            return type;
        }

        static final ByteToEnum<BlockCommandType> COMMAND_TYPE_ARRAY =
                new ByteToEnum<>(BlockCommandType.class, BlockCommandType::type) {};
    }

    abstract static class Token extends BlockCommand implements StorageCommand.TokenCommand {
        final NamedToken token;

        Token(BlockCommandSerialization serialization, NamedToken token, TokenType type) {
            super(serialization);
            BlockTokenLengthValidator.validateLength(token.name(), type, kernelVersion());
            this.token = token;
        }

        @Override
        public int tokenId() {
            return token.id();
        }

        @Override
        public boolean isInternal() {
            return token.isInternal();
        }

        @Override
        public String toString(Mask mask) {
            return format("%s{%s}", getClass().getSimpleName(), token.toString(mask));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Token token1 = (Token) o;
            return token.equals(token1.token);
        }

        @Override
        public int hashCode() {
            return Objects.hash(token);
        }
    }

    static class LabelToken extends Token {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(LabelToken.class);

        static LabelToken create(
                BlockCommandSerialization serialization, NamedToken token, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new LabelToken(serialization, token);
        }

        LabelToken(BlockCommandSerialization serialization, NamedToken token) {
            super(serialization, token, TokenType.LABEL);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeLabelTokenCommand(channel, this);
        }
    }

    static class RelationshipTypeToken extends Token {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(RelationshipTypeToken.class);

        static RelationshipTypeToken create(
                BlockCommandSerialization serialization, NamedToken token, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new RelationshipTypeToken(serialization, token);
        }

        RelationshipTypeToken(BlockCommandSerialization serialization, NamedToken token) {
            super(serialization, token, TokenType.RELATIONSHIP_TYPE);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeRelationshipTypeTokenCommand(channel, this);
        }
    }

    static class PropertyKeyToken extends Token {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(PropertyKeyToken.class);

        static PropertyKeyToken create(
                BlockCommandSerialization serialization, NamedToken token, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new PropertyKeyToken(serialization, token);
        }

        PropertyKeyToken(BlockCommandSerialization serialization, NamedToken token) {
            super(serialization, token, TokenType.PROPERTY_KEY);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writePropertyKeyTokenCommand(channel, this);
        }
    }

    public enum Mode // Don't change order, will break format
    {
        CREATE,
        UPDATE,
        DELETE
    }

    static class Schema extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(Schema.class);

        final SchemaRule descriptor;
        final Mode mode;

        static Schema create(
                BlockCommandSerialization serialization,
                SchemaRule descriptor,
                Mode mode,
                MemoryTracker memoryTracker) {
            GBPTreeSchemaStore.validateSchemaRule(descriptor, serialization.kernelVersion());
            return createWithoutValidation(serialization, descriptor, mode, memoryTracker);
        }

        // skip the validation on the read path from the tx-log
        static Schema createWithoutValidation(
                BlockCommandSerialization serialization,
                SchemaRule descriptor,
                Mode mode,
                MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new Schema(serialization, descriptor, mode);
        }

        Schema(BlockCommandSerialization serialization, SchemaRule descriptor, Mode mode) {
            super(serialization);
            this.descriptor = descriptor;
            this.mode = mode;
        }

        @Override
        void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {
            takeSchemaBoundaryLockForRecovery(lockService, descriptor.schema().entityType(), LockType.EXCLUSIVE);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeSchemaCommand(channel, this);
        }

        @Override
        public String toString(Mask mask) {
            return format("Schema[%s,id:%d,%s]", mode, descriptor.getId(), mask.filter(descriptor));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Schema schema = (Schema) o;
            return descriptor.equals(schema.descriptor) && mode == schema.mode;
        }

        @Override
        public int hashCode() {
            return Objects.hash(descriptor, mode);
        }
    }

    static class NodeCount extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(NodeCount.class);

        final int labelId;
        final long count;

        static NodeCount create(
                BlockCommandSerialization serialization, int labelId, long count, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new NodeCount(serialization, labelId, count);
        }

        NodeCount(BlockCommandSerialization serialization, int labelId, long count) {
            super(serialization);
            this.labelId = labelId;
            this.count = count;
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeNodeCountCommand(channel, this);
        }

        @Override
        public String toString(Mask mask) {
            return String.format("UpdateCounts[(%s) %s %d]", label(labelId), count < 0 ? "-" : "+", Math.abs(count));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            NodeCount nodeCount = (NodeCount) o;
            return labelId == nodeCount.labelId && count == nodeCount.count;
        }

        @Override
        public int hashCode() {
            return Objects.hash(labelId, count);
        }
    }

    static class RelationshipCount extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(RelationshipCount.class);

        final int startLabelId;
        final int typeId;
        final int endLabelId;
        final long count;

        static RelationshipCount create(
                BlockCommandSerialization serialization,
                int startLabelId,
                int typeId,
                int endLabelId,
                long count,
                MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new RelationshipCount(serialization, startLabelId, typeId, endLabelId, count);
        }

        RelationshipCount(
                BlockCommandSerialization serialization, int startLabelId, int typeId, int endLabelId, long count) {
            super(serialization);
            this.startLabelId = startLabelId;
            this.typeId = typeId;
            this.endLabelId = endLabelId;
            this.count = count;
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeRelationshipCountCommand(channel, this);
        }

        @Override
        public String toString(Mask mask) {
            return String.format(
                    "UpdateCounts[(%s)-%s->(%s) %s %d]",
                    label(startLabelId),
                    relationshipType(typeId),
                    label(endLabelId),
                    count < 0 ? "-" : "+",
                    Math.abs(count));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            RelationshipCount that = (RelationshipCount) o;
            return startLabelId == that.startLabelId
                    && typeId == that.typeId
                    && endLabelId == that.endLabelId
                    && count == that.count;
        }

        @Override
        public int hashCode() {
            return Objects.hash(startLabelId, typeId, endLabelId, count);
        }
    }

    public static final class VectorStoreCreateCommand extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorStoreCreateCommand.class);
        final Vector.CoordinateType coordinate;
        final int dimensions;

        static VectorStoreCreateCommand create(
                BlockCommandSerialization serialization,
                Vector.CoordinateType coordinate,
                int dimensions,
                MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new VectorStoreCreateCommand(serialization, coordinate, dimensions);
        }

        VectorStoreCreateCommand(
                BlockCommandSerialization serialization, Vector.CoordinateType coordinate, int dimensions) {
            super(serialization);
            this.coordinate = coordinate;
            this.dimensions = dimensions;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeVectorStoreCreateCommand(channel, this);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {
            lockService.acquireCustomLock(
                    RECOVERY_LOCK_TYPE_VECTOR_STORE,
                    new VectorStoreIdType(coordinate, dimensions).hashCode(),
                    LockType.EXCLUSIVE);
        }

        @Override
        public boolean equals(Object o) {
            if (o == this) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final VectorStoreCreateCommand that = (VectorStoreCreateCommand) o;
            return dimensions == that.dimensions && coordinate == that.coordinate;
        }

        @Override
        public int hashCode() {
            return new VectorStoreIdType(coordinate, dimensions).hashCode();
        }

        @Override
        public String toString(Mask mask) {
            return "VectorStoreCreate[%s, %d]".formatted(coordinate, dimensions);
        }
    }

    public static final class OntologyCommand extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(OntologyCommand.class);

        final String before;
        final String after;

        static OntologyCommand create(
                BlockCommandSerialization serialization, String before, String after, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE + HeapEstimator.sizeOf(before) + HeapEstimator.sizeOf(after));
            return new OntologyCommand(serialization, before, after);
        }

        OntologyCommand(BlockCommandSerialization serialization, String before, String after) {
            super(serialization);
            this.before = before;
            this.after = after;
        }

        @Override
        void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {
            lockService.acquireCustomLock(RECOVERY_LOCK_TYPE_ONTOLOGY, 0, LockType.EXCLUSIVE);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeOntologyCommand(channel, this);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            OntologyCommand that = (OntologyCommand) o;
            return Objects.equals(before, that.before) && Objects.equals(after, that.after);
        }

        @Override
        public int hashCode() {
            return Objects.hash(before, after);
        }

        @Override
        public String toString(Mask mask) {
            return "Ontology[before:%s, after:%s]"
                    .formatted(mask.filter(String.valueOf(before)), mask.filter(String.valueOf(after)));
        }
    }

    /**
     * In MVCC database forces creation of the new version of the specified page to include that page in transaction validation.
     */
    public static final class GhostWrite extends BlockCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(GhostWrite.class);

        final long pageId;

        static GhostWrite create(BlockCommandSerialization serialization, long pageId, MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new GhostWrite(serialization, pageId);
        }

        GhostWrite(BlockCommandSerialization serialization, long pageId) {
            super(serialization);
            this.pageId = pageId;
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeGhostWrite(channel, this);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            return pageId == ((GhostWrite) o).pageId;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(pageId);
        }

        @Override
        public String toString(Mask mask) {
            return "GhostWrite[x1 page:%d]".formatted(pageId);
        }
    }

    public interface Dispatcher {
        void handle(NodeCommand node) throws IOException;

        void handle(RelationshipsCommand relationships) throws IOException;

        void handle(LabelToken token) throws IOException;

        void handle(RelationshipTypeToken token) throws IOException;

        void handle(PropertyKeyToken token) throws IOException;

        void handle(Schema schema) throws IOException;

        void handle(NodeCount count) throws IOException;

        void handle(RelationshipCount count) throws IOException;

        void handle(UpgradeCommand upgrade) throws IOException;

        void handle(BlockEnrichmentCommand enrichment) throws IOException;

        void handle(VectorStoreCreateCommand vectorStoreCreateCommand) throws IOException;

        void handle(OntologyCommand ontologyCommand) throws IOException;

        void handle(GhostWrite ghostWrite) throws IOException;

        void handle(ValueIndexUpdateCommand node) throws IOException;

        void handle(TokenIndexUpdateCommand node) throws IOException;

        class Adapter implements Dispatcher {
            @Override
            public void handle(NodeCommand node) throws IOException {}

            @Override
            public void handle(RelationshipsCommand relationships) throws IOException {}

            @Override
            public void handle(LabelToken token) throws IOException {}

            @Override
            public void handle(RelationshipTypeToken token) throws IOException {}

            @Override
            public void handle(PropertyKeyToken token) throws IOException {}

            @Override
            public void handle(Schema schema) throws IOException {}

            @Override
            public void handle(NodeCount count) throws IOException {}

            @Override
            public void handle(RelationshipCount count) throws IOException {}

            @Override
            public void handle(UpgradeCommand upgrade) throws IOException {}

            @Override
            public void handle(ValueIndexUpdateCommand node) throws IOException {}

            @Override
            public void handle(TokenIndexUpdateCommand node) throws IOException {}

            @Override
            public void handle(BlockEnrichmentCommand enrichment) throws IOException {}

            @Override
            public void handle(VectorStoreCreateCommand vectorStoreCreateCommand) throws IOException {}

            @Override
            public void handle(OntologyCommand ontologyCommand) throws IOException {}

            @Override
            public void handle(GhostWrite ghostWrite) throws IOException {}
        }
    }

    public static final class UpgradeCommand extends BlockCommand implements VersionUpgradeCommand {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(UpgradeCommand.class);

        final KernelVersion from;
        final KernelVersion to;
        final LogFormat logFormatTo;

        public static UpgradeCommand create(
                BlockCommandSerialization serialization,
                KernelVersion from,
                KernelVersion to,
                LogFormat logFormatTo,
                MemoryTracker memoryTracker) {
            memoryTracker.allocateHeap(SHALLOW_SIZE);
            return new UpgradeCommand(serialization, from, to, logFormatTo);
        }

        UpgradeCommand(
                BlockCommandSerialization serialization, KernelVersion from, KernelVersion to, LogFormat logFormatTo) {
            super(serialization); // upgrade commands are the last command to be in the "old" version
            this.from = from;
            this.to = to;
            this.logFormatTo = logFormatTo;
        }

        @Override
        public void serialize(WritableChannel channel) throws IOException {
            serialization.writeUpgradeCommand(channel, this);
        }

        @Override
        public boolean accept(Dispatcher applier) throws IOException {
            applier.handle(this);
            return false;
        }

        @Override
        public boolean equals(Object obj) {
            if (obj == this) {
                return true;
            }
            if (obj == null || obj.getClass() != this.getClass()) {
                return false;
            }
            final var that = (UpgradeCommand) obj;
            return Objects.equals(this.from, that.from)
                    && Objects.equals(this.to, that.to)
                    && this.logFormatTo == that.logFormatTo;
        }

        @Override
        public int hashCode() {
            return Objects.hash(from, to, logFormatTo);
        }

        @Override
        public KernelVersion toVersion() {
            return to;
        }

        @Override
        public String toString(Mask mask) {
            return "UpgradeKernelVersion[" + from.name() + " to " + to.name() + ", logFormat " + logFormatTo + ']';
        }
    }
}
