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

import static org.neo4j.collection.trackable.HeapTrackingCollections.newArrayList;
import static org.neo4j.collection.trackable.HeapTrackingCollections.newLongObjectMap;
import static org.neo4j.collection.trackable.HeapTrackingCollections.newLongSet;
import static org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1DataHeaderMayHaveDense;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.Consumer;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongHashSet;
import org.neo4j.collection.trackable.HeapTrackingLongObjectHashMap;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * Contains all logic about making graph data changes to a Block store, everything from loading and modifying data to serializing
 * and overflowing into larger records or dense store.
 */
public class GraphUpdates implements AutoCloseable {
    private final Stores stores;
    private final BlockCommandSerialization serialization;
    private final IdSequenceProvider<?> idSequenceProvider;
    private final BlockFormatVersion version;
    private final CommitSerializationBuffers commitSerializationBuffers;
    private final MemoryTracker memoryTracker;
    private final Tombstones tombstones;
    private final StoreCursors storeCursors;
    private HeapTrackingLongObjectHashMap<Mutation> mutations;
    private HeapTrackingLongHashSet x1GhostWritePages;
    private final CursorContext cursorContext;
    private final boolean multiversion;

    private static class Mutation {
        private MutableNode node;
        private MutableRelationships relationships;

        private Mutation create() {
            node = MutableNode.create();
            relationships = MutableRelationships.create();
            return this;
        }

        private void delete() {
            if (node == null) {
                node = MutableNode.delete();
            }
            if (relationships == null) {
                relationships = MutableRelationships.delete();
            } else {
                // Relationships are removed first, so it must be possible
                // to transition from an update mutable to a deleted mutable.
                relationships.deleted();
            }
        }

        private MutableNode update() {
            if (node == null) {
                node = MutableNode.update();
            }
            return node;
        }

        private MutableRelationships updateRelationships() {
            if (relationships == null) {
                relationships = MutableRelationships.update();
            }
            return relationships;
        }
    }

    GraphUpdates(
            Stores stores,
            BlockCommandSerialization serialization,
            CommitSerializationBuffers commitSerializationBuffers,
            Tombstones tombstones,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            IdSequenceProvider<?> idSequenceProvider,
            boolean multiversion) {
        this.stores = stores;
        this.serialization = serialization;
        this.idSequenceProvider = idSequenceProvider;
        this.multiversion = multiversion;
        this.version = stores.layoutVersion().latestSupportedVersion(serialization.kernelVersion());
        stores.layoutVersion().assertValidVersion(version);
        this.commitSerializationBuffers = commitSerializationBuffers;
        this.tombstones = tombstones;
        this.memoryTracker = memoryTracker;
        this.cursorContext = cursorContext;
        this.storeCursors = storeCursors;
        this.mutations = newLongObjectMap(memoryTracker);
    }

    public void create(long nodeId) {
        mutations.put(nodeId, new Mutation().create());
    }

    void delete(long nodeId) {
        mutations.getIfAbsentPut(nodeId, Mutation::new).delete();
    }

    void updateNodeProperties(long nodeId, Iterable<StorageProperty> added, IntIterable removed) {
        mutations.getIfAbsentPut(nodeId, Mutation::new).update().updateProperties(nodeId, added, removed);
    }

    void updateLabels(long nodeId, IntSet added, IntSet removed) {
        mutations.getIfAbsentPut(nodeId, Mutation::new).update().updateLabels(added, removed);
    }

    private void trackRelationship(Relationship relationship, long nodeId, long otherNodeId) {
        // Track the relationship modifications on outgoing end
        mutations.getIfAbsentPut(nodeId, Mutation::new).updateRelationships().track(relationship);

        // Also track on incoming end if it is not the same as the outgoing
        if (nodeId != otherNodeId) {
            mutations
                    .getIfAbsentPut(otherNodeId, Mutation::new)
                    .updateRelationships()
                    .track(relationship);
        }
    }

    void createRelationship(
            long relationshipId, int type, long nodeId, long otherNodeId, Iterable<StorageProperty> properties) {
        if (type < 0 || type > BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID) {
            throw new IllegalArgumentException("Illegal relationship type token ID " + type);
        }

        // Create the relationship that is to be written on both ends
        final var relationship = Relationship.create(relationshipId, nodeId, otherNodeId, type, true, properties);
        trackRelationship(relationship, nodeId, otherNodeId);
        if (multiversion) {
            ghostWriteConstrainedEndpoints(type, nodeId, otherNodeId);
        }
    }

    /**
     * Makes this relationship creation conflict with a concurrent label change on a constrained endpoint.
     */
    private void ghostWriteConstrainedEndpoints(int type, long startNode, long endNode) {
        var constrained = EndpointConstrainedTypes.of(stores.schemaCache);
        if (constrained.startTypes().contains(type)) {
            ghostWriteX1(startNode);
        }
        if (constrained.endTypes().contains(type)) {
            ghostWriteX1(endNode);
        }
    }

    void deleteRelationship(long relationshipId, int type, long nodeId, long otherNodeId) {
        var relationship = Relationship.delete(relationshipId, nodeId, otherNodeId, type, true);
        trackRelationship(relationship, nodeId, otherNodeId);
    }

    /**
     * A relationship created and deleted within this batch, so it isn't part of the updates. Only its tombstone is
     * written, keeping its local id reserved for the rest of the transaction.
     */
    void relationshipDeletedInThisBatch(long relationshipId) {
        if (RelationshipId.isMapped(relationshipId)) {
            return;
        }
        long ownerNodeId = RelationshipId.LocalScheme.decode(relationshipId).nodeId(relationshipId);
        Mutation mutation = mutations.get(ownerNodeId);
        if (mutation == null) {
            if (!relationshipsInUse(ownerNodeId)) {
                // The owner was created and deleted within this batch as well
                return;
            }
            mutation = new Mutation();
            mutations.put(ownerNodeId, mutation);
        }
        mutation.updateRelationships().trackDeletedInThisBatch(relationshipId);
    }

    private boolean relationshipsInUse(long nodeId) {
        X1Record x1 = commitSerializationBuffers.relationshipsX1();
        return stores.x1Store.relationships.read(storeCursors, x1, nodeId) && x1.inUse();
    }

    void updateRelationship(
            long relationshipId,
            int type,
            long nodeId,
            long otherNodeId,
            Iterable<StorageProperty> added,
            IntIterable removed) {
        var relationship = Relationship.update(relationshipId, nodeId, otherNodeId, type, true);
        relationship.updateProperties(added, removed);
        trackRelationship(relationship, nodeId, otherNodeId);
    }

    void lockNodesIfBothDense(long nodeA, long nodeB) {
        if (mayHaveDense(nodeA) && (nodeA == nodeB || mayHaveDense(nodeB))) {
            ghostWriteX1(nodeA);
            ghostWriteX1(nodeB);
        }
    }

    private void ghostWriteX1(long nodeId) {
        if (x1GhostWritePages == null) {
            x1GhostWritePages = newLongSet(memoryTracker);
        }
        x1GhostWritePages.add(stores.x1Store.idPage(nodeId));
    }

    private boolean mayHaveDense(long nodeId) {
        X1Record x1 = commitSerializationBuffers.relationshipsX1();
        return stores.x1Store.relationships.read(storeCursors, x1, nodeId)
                && x1.inUse()
                && relationshipX1DataHeaderMayHaveDense(readRelationshipX1DataHeader(x1.data()));
    }

    public void extractUpdates(Consumer<StorageCommand> commands)
            throws ConstraintViolationTransactionFailureException {
        if (mutations == null) {
            return;
        }

        try (SerializationContext ctx = serializationContext(
                        serialization,
                        version,
                        stores,
                        tombstones,
                        commitSerializationBuffers,
                        storeCursors,
                        cursorContext,
                        memoryTracker,
                        idSequenceProvider,
                        multiversion,
                        multiversion);
                HeapTrackingLongHashSet writtenX1Pages = multiversion ? newLongSet(memoryTracker) : null;
                HeapTrackingArrayList<StorageCommand> nodeCreations = newArrayList(memoryTracker);
                HeapTrackingArrayList<StorageCommand> otherCommands = newArrayList(memoryTracker);
                HeapTrackingArrayList<StorageCommand> nodeDeletions = newArrayList(memoryTracker)) {
            for (var keyValue : mutations.keyValuesView()) {
                var nodeId = keyValue.getOne();
                var mutation = keyValue.getTwo();
                if (mutation.relationships != null) {
                    RelationshipsCommand relationships = mutation.relationships.serialize(nodeId, ctx);
                    trackX1Write(relationships, writtenX1Pages);
                    otherCommands.add(relationships);
                }
                if (mutation.node != null) {
                    NodeCommand node = mutation.node.serialize(nodeId, ctx);
                    trackX1Write(node, writtenX1Pages);
                    // A change outside x1, e.g. to node.xd or huge properties, still conflicts on the node's x1 page,
                    // and that page is validated before the node's other pages
                    if (multiversion && node.mode == BlockCommand.Mode.UPDATE && node.x1 == null) {
                        emitX1GhostWrite(stores.x1Store.idPage(nodeId), otherCommands::add, writtenX1Pages);
                    }
                    switch (node.mode) {
                        case CREATE -> nodeCreations.add(node);
                        case UPDATE -> otherCommands.add(node);
                        case DELETE -> nodeDeletions.add(node);
                    }
                }
            }

            // Pass 1: Created nodes
            for (var command : nodeCreations) {
                commands.accept(command);
            }
            // Pass 2: Other commands
            //  (relationship updates including new and deleted relationships, X1 ghost writes, node updates)
            for (var command : otherCommands) {
                commands.accept(command);
            }
            // Pass 3: Deleted nodes
            for (var command : nodeDeletions) {
                commands.accept(command);
            }
            extractX1GhostWrites(commands, writtenX1Pages);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        close();
    }

    private void trackX1Write(X1XdCommand command, HeapTrackingLongHashSet writtenX1Pages) {
        if (writtenX1Pages != null && (command.mode == BlockCommand.Mode.DELETE || command.x1 != null)) {
            writtenX1Pages.add(stores.x1Store.idPage(command.nodeId));
        }
    }

    private void extractX1GhostWrites(Consumer<StorageCommand> commands, HeapTrackingLongHashSet writtenX1Pages) {
        if (x1GhostWritePages != null) {
            for (var pages = x1GhostWritePages.longIterator(); pages.hasNext(); ) {
                emitX1GhostWrite(pages.next(), commands, writtenX1Pages);
            }
        }
    }

    private void emitX1GhostWrite(
            long pageId, Consumer<StorageCommand> commands, HeapTrackingLongHashSet writtenX1Pages) {
        if (writtenX1Pages == null || writtenX1Pages.add(pageId)) {
            commands.accept(BlockCommand.GhostWrite.create(serialization, pageId, memoryTracker));
        }
    }

    @Override
    public void close() {
        if (mutations != null) {
            mutations.close();
            mutations = null;
        }
        if (x1GhostWritePages != null) {
            x1GhostWritePages.close();
            x1GhostWritePages = null;
        }
    }

    public static VersionCustomizations versionCustomizations(KernelVersion version) {
        return BlockCommandReaderFactory.INSTANCE.get(version).versionCustomizations();
    }

    public interface VersionCustomizations {
        VersionCustomizations SUPPORT_EVERYTHING = new GraphUpdates.VersionCustomizations() {
            @Override
            public boolean supportsRelationshipPropertiesDataOffload() {
                return true;
            }

            @Override
            public boolean supportsIdenticalPropertyValueTracking() {
                return true;
            }

            @Override
            public boolean supportsUUIDValueType() {
                return true;
            }

            @Override
            public boolean supportsVectorArrayValueType() {
                return true;
            }

            @Override
            public boolean supportsFloat16VectorValueType() {
                return true;
            }
        };

        boolean supportsRelationshipPropertiesDataOffload();

        boolean supportsIdenticalPropertyValueTracking();

        boolean supportsUUIDValueType();

        boolean supportsVectorArrayValueType();

        boolean supportsFloat16VectorValueType();
    }

    public static SerializationContext serializationContext(
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            Stores stores,
            Tombstones tombstones,
            CommitSerializationBuffers commitSerializationBuffers,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            IdSequenceProvider<?> idSequenceProvider,
            boolean multiversion) {
        return serializationContext(
                serialization,
                version,
                stores,
                tombstones,
                commitSerializationBuffers,
                storeCursors,
                cursorContext,
                memoryTracker,
                idSequenceProvider,
                multiversion,
                false);
    }

    public static SerializationContext serializationContext(
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            Stores stores,
            Tombstones tombstones,
            CommitSerializationBuffers commitSerializationBuffers,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            IdSequenceProvider idSequenceProvider,
            boolean multiversion,
            boolean useIndexCommands) {
        return new SerializationContext(
                serialization,
                version,
                stores,
                tombstones,
                commitSerializationBuffers,
                NodeRelsFormat.reader(stores.recordSizes),
                new MutableRelationships.Updater(stores, memoryTracker),
                storeCursors,
                cursorContext,
                memoryTracker,
                idSequenceProvider,
                multiversion,
                useIndexCommands,
                new TrackedReusableBlockByteBuffer(memoryTracker));
    }

    /**
     * Rather use the {@link #serializationContext(BlockCommandSerialization, BlockFormatVersion, Stores, Tombstones, CommitSerializationBuffers, StoreCursors, CursorContext, MemoryTracker, IdSequenceProvider, boolean)}
     * factory method, which creates some of its fields from other provided parameters.
     */
    public record SerializationContext(
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            Stores stores,
            Tombstones tombstones,
            CommitSerializationBuffers commitSerializationBuffers,
            NodeRelsFormat.Reader nodeRelsReader,
            MutableRelationships.Updater updater,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            IdSequenceProvider<?> idSequenceProvider,
            boolean multiversion,
            boolean useIndexCommands,
            TrackedReusableBlockByteBuffer reusedBuffer)
            implements Closeable {
        @Override
        public void close() throws IOException {
            updater.close();
        }
    }
}
