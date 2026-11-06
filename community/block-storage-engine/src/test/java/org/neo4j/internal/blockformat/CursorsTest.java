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
import static java.util.Collections.singleton;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.MinimalTestBlockTransactionApplier.NO_MONITOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.function.ToLongFunction;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer.TracingCursorAccessPatternTracer;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer.TracingThreadAccess;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdGeneratorSupplier;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Value;
import org.neo4j.wal.EmptyLogTailMetadata;

@RandomSupportExtension
@EphemeralPageCacheExtension
abstract class CursorsTest {
    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    @Inject
    PageCache pageCache;

    @Inject
    RandomSupport random;

    private final LifeSupport life = new LifeSupport();

    Stores stores;
    IdGeneratorSupplier idGeneratorSupplier;
    SharedStore x1Store;
    final TracingCursorAccessPatternTracer accessPatternTracer = new TracingCursorAccessPatternTracer();
    BlockCursorFactory cursorFactory;
    BlockAnalysis analysis;
    GraphUpdates graphUpdates;
    BlockCachedStoreCursors storeCursors;
    TimestampTombstonesFormat tombstones;
    private RelationshipIdCache relationshipIdCache;
    LogMetadataProvider logMetadataProvider;

    @BeforeEach
    void startStore() throws IOException {
        final var config = Config.defaults();
        final var logTailMetadata = new EmptyLogTailMetadata(config);
        logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        stores = Stores.blockStores(
                        fs,
                        BlockDatabaseLayout.ofFlat(directory.directory("db")),
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        logMetadataProvider)
                .with(accessPatternTracer)
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .build();
        life.add(stores);
        life.start();
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(),
                                stores.getLogMetadataProvider().kernelVersion())
                        .build())
                .reset();
        idGeneratorSupplier = stores.idGeneratorSupplier;
        storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        x1Store = stores.x1Store;
        cursorFactory = new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, accessPatternTracer);
        analysis = new BlockAnalysis(stores);
        // All deletes will generate tombstones
        tombstones = TimestampTombstonesFormat.forTesting(0L, 1L);
        relationshipIdCache = new RelationshipIdCache(stores, NO_TRACING, tombstones, INSTANCE);
    }

    @AfterEach
    void stopStore() {
        analysis.close();
        life.shutdown();
        storeCursors.close();
    }

    Node node() {
        var id = x1Store.idGenerator().nextId(NULL_CONTEXT);
        graphUpdates.create(id);
        return new Node(id);
    }

    Node existingNode(long id) {
        return new Node(id);
    }

    RelationshipData relationship(int type) {
        return node().relationshipAndReturn(type, node());
    }

    @BeforeEach
    void reset() {
        graphUpdates = BlockCommandReaderFactory.INSTANCE
                .get(logMetadataProvider.kernelVersion())
                .instantiateGraphUpdates(
                        stores,
                        new CommitSerializationBuffers(stores),
                        tombstones,
                        INSTANCE,
                        NULL_CONTEXT,
                        storeCursors,
                        new BlockTransactionIdSequenceProvider(idGeneratorSupplier),
                        false);
        tombstones.initialize(() -> 0L, 0L);
        relationshipIdCache.initialize(NULL_CONTEXT, storeCursors);
    }

    void store(BlockCommand.Dispatcher monitor) {
        try {
            try (MinimalTestBlockTransactionApplier applier =
                    new MinimalTestBlockTransactionApplier(stores, monitor, storeCursors, logMetadataProvider)) {
                graphUpdates.extractUpdates(applier);
            }
            reset();
        } catch (ConstraintViolationTransactionFailureException e) {
            throw new RuntimeException(e);
        }
    }

    void store() {
        store(NO_MONITOR);
    }

    class Node {
        final long id;

        Node(long id) {
            this.id = id;
        }

        long id() {
            return id;
        }

        BlockNodeCursor placeNodeCursorAt() {
            BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
            nodeCursor.single(id());
            assertThat(nodeCursor.next()).isTrue();
            return nodeCursor;
        }

        Node delete() {
            graphUpdates.delete(id);
            return this;
        }

        Node labels(int[] added) {
            graphUpdates.updateLabels(id, IntSets.mutable.of(added), IntSets.immutable.empty());
            return this;
        }

        Node labels(int[] added, int[] removed) {
            graphUpdates.updateLabels(id, IntSets.mutable.of(added), IntSets.mutable.of(removed));
            return this;
        }

        Node property(int propertyKeyId, Value value) {
            graphUpdates.updateNodeProperties(
                    id, singleton(new PropertyKeyValue(propertyKeyId, value)), IntSets.immutable.empty());
            return this;
        }

        Node properties(IntObjectMap<Value> properties) {
            graphUpdates.updateNodeProperties(id, convertPropertiesMap(properties), IntSets.immutable.empty());
            return this;
        }

        Node removeProperty(int key) {
            graphUpdates.updateNodeProperties(id, emptyList(), IntSets.immutable.of(key));
            return this;
        }

        Node removeProperties(MutableIntSet removes) {
            graphUpdates.updateNodeProperties(id, emptyList(), removes);
            return this;
        }

        Node relationship(int type, Node otherNode) {
            return relationship(type, otherNode, IntObjectMaps.immutable.empty());
        }

        Node relationship(int type, Node otherNode, IntObjectMap<Value> properties) {
            createRelationship(type, otherNode, properties);
            return this;
        }

        Node deleteRelationship(RelationshipData relationship) {
            graphUpdates.deleteRelationship(
                    relationship.id(), relationship.type(), relationship.startNode(), relationship.endNode());
            return this;
        }

        RelationshipData relationshipAndReturn(int type, Node otherNode) {
            return relationshipAndReturn(type, otherNode, IntObjectMaps.immutable.empty());
        }

        RelationshipData relationshipAndReturn(int type, Node otherNode, IntObjectMap<Value> properties) {
            return createRelationship(type, otherNode, properties);
        }

        private RelationshipData createRelationship(int type, Node otherNode, IntObjectMap<Value> properties) {
            long relationshipId = stores.relationshipIdGenerator()
                    .reserveId(
                            id(),
                            otherNode.id(),
                            type,
                            ResourceLocker.IGNORE,
                            LockTracer.NONE,
                            relationshipIdCache,
                            !nodeExists(id()),
                            !nodeExists(otherNode.id()),
                            NULL_CONTEXT);
            Collection<StorageProperty> addedProperties = convertPropertiesMap(properties);
            graphUpdates.createRelationship(relationshipId, type, id(), otherNode.id(), addedProperties);
            return new RelationshipData(relationshipId, type, id(), otherNode.id(), addedProperties);
        }
    }

    private boolean nodeExists(long id) {
        return x1Store.exists(storeCursors, id);
    }

    enum EntityAndPropertyConnector {
        DIRECT {
            @Override
            void connect(
                    StorageEntityCursor entityCursor,
                    StoragePropertyCursor propertyCursor,
                    PropertySelection selection) {
                entityCursor.properties(propertyCursor, selection);
            }
        },
        REFERENCE {
            @Override
            void connect(
                    StorageEntityCursor entityCursor,
                    StoragePropertyCursor propertyCursor,
                    PropertySelection selection) {
                if (entityCursor instanceof StorageNodeCursor) {
                    propertyCursor.initNodeProperties(entityCursor.propertiesReference(), selection);
                } else {
                    propertyCursor.initRelationshipProperties(entityCursor.propertiesReference(), selection);
                }
            }
        },
        DIRECT_REFERENCE {
            @Override
            void connect(
                    StorageEntityCursor entityCursor,
                    StoragePropertyCursor propertyCursor,
                    PropertySelection selection) {
                if (entityCursor instanceof StorageNodeCursor) {
                    propertyCursor.initNodeProperties((StorageNodeCursor) entityCursor, selection);
                } else {
                    propertyCursor.initRelationshipProperties((StorageRelationshipCursor) entityCursor, selection);
                }
            }
        };

        abstract void connect(
                StorageEntityCursor entityCursor, StoragePropertyCursor propertyCursor, PropertySelection selection);
    }

    void assertPhysicalLayout(long nodeId, BlockAnalysis.PhysicalLayout expectedLayout) {
        assertThat(analysis.matchesPhysicalLayout(nodeId, expectedLayout)).isTrue();
    }

    MutableIntObjectMap<Value> readProperties(
            long nodeId,
            StorageNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            PropertySelection selection) {
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        return readProperties(nodeCursor, propertyCursor, selection);
    }

    MutableIntObjectMap<Value> readProperties(
            StorageEntityCursor entityCursor, StoragePropertyCursor propertyCursor, PropertySelection selection) {
        entityCursor.properties(propertyCursor, selection);
        return readProperties(propertyCursor);
    }

    MutableIntObjectMap<Value> readProperties(StoragePropertyCursor propertyCursor) {
        MutableIntObjectMap<Value> readProperties = IntObjectMaps.mutable.empty();
        while (propertyCursor.next()) {
            readProperties.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
        }
        return readProperties;
    }

    Set<RelationshipData> readRelationships(
            long nodeId,
            StorageNodeCursor nodeCursor,
            StorageRelationshipTraversalCursor relationshipCursor,
            StoragePropertyCursor propertyCursor,
            RelationshipSelection relationshipSelection) {
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        nodeCursor.relationships(relationshipCursor, relationshipSelection);
        return readRelationships(relationshipCursor, propertyCursor);
    }

    /**
     * @param propertyCursor if {@code null} then don't read properties.
     */
    Set<RelationshipData> readRelationships(
            StorageRelationshipTraversalCursor cursor, StoragePropertyCursor propertyCursor) {
        Set<RelationshipData> relationships = new HashSet<>();
        while (cursor.next()) {
            Collection<StorageProperty> properties = Collections.emptyList();
            if (propertyCursor != null) {
                properties = convertPropertiesMap(readProperties(cursor, propertyCursor, ALL_PROPERTIES));
            }
            relationships.add(new RelationshipData(
                    cursor.entityReference(),
                    cursor.type(),
                    cursor.sourceNodeReference(),
                    cursor.targetNodeReference(),
                    properties));
        }
        return relationships;
    }

    long accessPatternSum(ToLongFunction<TracingThreadAccess> map) {
        return accessPatternTracer.allTracers.stream().mapToLong(map).sum();
    }

    protected int[] intArray(int from, int to) {
        int[] labelsLargerThanX1 = new int[to - from];
        for (int i = 0; i < labelsLargerThanX1.length; i++) {
            labelsLargerThanX1[i] = from + i;
        }
        return labelsLargerThanX1;
    }

    private static Collection<StorageProperty> convertPropertiesMap(IntObjectMap<Value> properties) {
        Collection<StorageProperty> addedProperties = new ArrayList<>();
        properties.forEachKeyValue((key, value) -> addedProperties.add(new PropertyKeyValue(key, value)));
        return addedProperties;
    }
}
