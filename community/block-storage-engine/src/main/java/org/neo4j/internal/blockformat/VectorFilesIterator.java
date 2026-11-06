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

import static org.neo4j.internal.blockformat.AbstractVectorStoreHolder.instantiateVectorStoresTree;
import static org.neo4j.internal.blockformat.VectorStoresLayout.VECTOR_STORES_LAYOUT;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.index.internal.gbptree.TreeFileNotFoundException;
import org.neo4j.internal.blockformat.VectorStoresLayout.Key;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.helpers.collection.PrefetchingResourceIterator;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.NullValue;

class VectorFilesIterator extends PrefetchingResourceIterator<VectorFile> {
    protected final BlockDatabaseLayout blockDatabaseLayout;
    protected final GBPTree<Key, NullValue> tree;
    protected final CursorContext cursorContext;
    protected final Seeker<Key, NullValue> seek;

    VectorFilesIterator(
            GBPTree<Key, NullValue> tree, BlockDatabaseLayout blockDatabaseLayout, CursorContext cursorContext) {
        this.tree = tree;
        this.blockDatabaseLayout = blockDatabaseLayout;
        this.cursorContext = cursorContext;

        final Key low = VECTOR_STORES_LAYOUT.newKey();
        final Key high = VECTOR_STORES_LAYOUT.newKey();
        VECTOR_STORES_LAYOUT.initializeAsLowest(low);
        VECTOR_STORES_LAYOUT.initializeAsHighest(high);

        try {
            this.seek = tree.seek(low, high, cursorContext);
        } catch (IOException cause) {
            throw new UncheckedIOException(cause);
        }
    }

    @Override
    protected VectorFile fetchNextOrNull() {
        try {
            if (!seek.next()) {
                return null;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        final Key key = seek.key();
        return blockDatabaseLayout.vectorFile(key.coordinateType, key.dimensions);
    }

    @Override
    public void close() {
        // noinspection EmptyTryBlock
        try (seek) {
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    ///  Reads existing vector files from a [GBPTree].
    static ResourceIterator<VectorFile> standalone(
            FileSystemAbstraction filesystem,
            BlockDatabaseLayout blockDatabaseLayout,
            String databaseName,
            PageCache pageCache,
            CursorContext cursorContext) {
        final ImmutableSet<OpenOption> openOptions = Stores.openOptions(
                Config.newBuilder()
                        // Never MVCC here, because
                        // - it should not be needed for this tree
                        // - we pass in an empty dependency resolver, which would crash when using MVCC here.
                        .set(GraphDatabaseSettings.db_format, BlockStoreVersion.DEFAULT_NAME)
                        .build(),
                pageCache);

        final GBPTree<Key, NullValue> tree = instantiateVectorStoresTree(
                pageCache,
                filesystem,
                blockDatabaseLayout.vectorStoresStore(),
                RecoveryCleanupWorkCollector.ignore(),
                true,
                openOptions,
                databaseName,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                EmptyDependencyResolver.EMPTY_RESOLVER);

        final VectorFilesIterator iterator = new VectorFilesIterator(tree, blockDatabaseLayout, cursorContext);
        return Iterators.resourceIterator(iterator, () -> IOUtils.closeAllUnchecked(iterator, tree));
    }

    /// An iterator of vector files, or an empty iterator if the tree does not exist
    /// This can happen if the [GBPTree] has crashed before checkpointing writing the initial state pages
    static ResourceIterator<VectorFile> standaloneOrEmpty(
            FileSystemAbstraction fileSystem,
            BlockDatabaseLayout blockDatabaseLayout,
            String databaseName,
            PageCache pageCache,
            CursorContext cursorContext) {
        try {
            return standalone(fileSystem, blockDatabaseLayout, databaseName, pageCache, cursorContext);
        } catch (TreeFileNotFoundException ignored) {
            return Iterators.emptyResourceIterator();
        }
    }
}
