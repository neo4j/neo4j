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
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.blockformat.huge.SingleRootHugeEntityStore;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;

class SingleRootHugeEntityStoreTest extends HugeEntityStoreTest {

    @Override
    protected HugeEntityStore startStore() {
        return new SingleRootHugeEntityStore(
                pageCache,
                filesystem,
                layout.hugeEntityStore(),
                immediate(),
                false,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                config,
                "db",
                bigPropertyValueStore,
                vectorStores,
                Stores.openOptions(config, pageCache),
                LAYOUT_VERSION,
                EmptyDependencyResolver.EMPTY_RESOLVER);
    }

    @Override
    @ParameterizedTest
    @EnumSource(EntityType.class)
    void shouldDeleteEntitiesFromStore(EntityType entityType) throws IOException {
        var entityIds = randomEntityIds();
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            for (var entityId : entityIds) {
                store.createHugeProperties(entityId, entityType, NULL_CONTEXT); // no-op
                var properties = randomProperties();
                for (var key : properties.keySet().toSortedArray()) {
                    updater.setProperty(
                            entityId, entityType, key, serialize(entityId, entityType, properties.get(key)));
                }
            }
        }

        for (var entityId : entityIds) {
            var readProps = store.readProperties(
                    entityId,
                    entityType,
                    org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES,
                    new SpecificStoreCursors(bigPropertyValueStore),
                    NULL_CONTEXT,
                    false,
                    new TrackedReusableBlockByteBuffer(org.neo4j.memory.EmptyMemoryTracker.INSTANCE));
            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                for (var key : readProps.keys()) {
                    updater.removeProperty(entityId, entityType, key);
                }
            }
        }

        for (var entityId : entityIds) {
            assertThat(store.hasProperties(entityId, entityType, NULL_CONTEXT)).isFalse();
            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                updater.setProperty(
                        entityId,
                        entityType,
                        0,
                        serialize(entityId, entityType, org.neo4j.values.storable.Values.intValue(1)));
            }
        }
    }
}
