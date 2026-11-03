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
package org.neo4j.index.internal.gbptree;

import static java.lang.String.format;
import static org.neo4j.index.internal.gbptree.TreeNodeUtil.NO_NODE_FLAG;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree.Monitor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;

/**
 * The {@link Writer} for {@link DataTree#W_SORTED_LOAD}, building every level with a {@link SortedLoadBuilder}. Whether
 * a key equals the previous one is decided by the comparison the tree uses to find where a key goes.
 */
class GBPTreeSortedLoadWriter<K, V> implements Writer<K, V> {
    private final GBPTreeSortedLoad<K, V> load;
    private final Consumer<Throwable> exceptionMessageAppender;

    private boolean open;
    private SortedLoadBuilder<K, V> builder;

    GBPTreeSortedLoadWriter(
            Layout<K, V> layout,
            PagedFile pagedFile,
            LeafNodeBehaviour<K, V> leafNode,
            InternalNodeBehaviour<K> internalNode,
            byte layerType,
            TreeRootExchange rootExchange,
            ReadWriteLock checkpointLock,
            ReadWriteLock writerLock,
            FreelistIdProvider freeList,
            Monitor monitor,
            Consumer<Throwable> exceptionMessageAppender,
            StructureWriteLog structureWriteLog,
            boolean exclusive,
            TreeNodeLatchService rootLatchService,
            boolean appendFastPath) {
        this.exceptionMessageAppender = exceptionMessageAppender;
        this.load = new GBPTreeSortedLoad<>(
                layout,
                pagedFile,
                leafNode,
                internalNode,
                layerType,
                rootExchange,
                checkpointLock,
                writerLock,
                freeList,
                monitor,
                exceptionMessageAppender,
                structureWriteLog,
                0,
                exclusive,
                rootLatchService,
                appendFastPath);
    }

    void initialize(
            LongSupplier generationSupplier, BooleanSupplier mustEagerlyFlushSupplier, CursorContext cursorContext)
            throws IOException {
        load.initialize(generationSupplier, mustEagerlyFlushSupplier, cursorContext);
        open = true;
        boolean success = false;
        try {
            builder = load.newWriterBuilder(cursorContext);
            success = true;
        } finally {
            if (!success) {
                open = false;
                load.close();
            }
        }
    }

    @Override
    public void put(K key, V value) {
        merge(key, value, ValueMergers.overwrite());
    }

    @Override
    public void merge(K key, V value, ValueMerger<K, V> valueMerger) {
        if (builder.broken()) {
            throw load.appendTreeInformation(new IllegalStateException(
                    "A sorted load cannot continue after it failed to write an entry, it will not be published"));
        }
        try {
            builder.merge(key, value, valueMerger);
        } catch (IOException e) {
            exceptionMessageAppender.accept(e);
            throw new UncheckedIOException(e);
        } catch (Throwable t) {
            exceptionMessageAppender.accept(t);
            throw t;
        }
    }

    @Override
    public void mergeIfExists(K key, V value, ValueMerger<K, V> valueMerger) {
        throw new UnsupportedOperationException("A sorted load only adds entries");
    }

    @Override
    public V remove(K key) {
        throw new UnsupportedOperationException("A sorted load only adds entries");
    }

    @Override
    public void execute(TreeWriteOperation<K, V> operation) {
        throw new UnsupportedOperationException("A sorted load only adds entries");
    }

    @Override
    public void yield() {}

    @Override
    public void close() {
        if (!open) {
            throw load.appendTreeInformation(
                    new IllegalStateException(format("Tried to close writer, but writer is already closed. %s", this)));
        }
        try {
            long newRootId = builder.topNodeId();
            builder.close();
            if (builder.broken()) {
                builder.releaseBuiltNodes();
            } else if (newRootId != NO_NODE_FLAG) {
                load.publishRoot(newRootId);
            }
        } catch (IOException e) {
            exceptionMessageAppender.accept(e);
            throw new UncheckedIOException(e);
        } catch (Throwable t) {
            exceptionMessageAppender.accept(t);
            throw t;
        } finally {
            open = false;
            load.close();
        }
    }

    @Override
    public String toString() {
        return format("%s[%s, %s]", getClass().getSimpleName(), load, builder);
    }
}
