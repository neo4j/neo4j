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
package org.neo4j.internal.blockformat.counts;

import static java.lang.String.format;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;

import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.MutableSet;
import org.eclipse.collections.impl.factory.Sets;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.internal.blockformat.BlockLimitations;
import org.neo4j.internal.counts.CountUpdater;
import org.neo4j.internal.counts.CountsKey;
import org.neo4j.internal.counts.CountsValue;
import org.neo4j.internal.counts.GBPTreeGenericCountsStore;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;

public class BlockGBPTreeRelationshipDegreesStore extends GBPTreeGenericCountsStore
        implements BlockRelationshipDegreesStore {
    private static final String NAME = "Relationship degrees store";
    static final byte TYPE_DEGREE = (byte) 3;

    public BlockGBPTreeRelationshipDegreesStore(
            PageCache pageCache,
            StoreFile storeFile,
            FileSystemAbstraction fileSystem,
            RecoveryCleanupWorkCollector recoveryCollector,
            BlockDegreesRebuilder rebuilder,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            Monitor monitor,
            String databaseName,
            int maxCacheSize,
            InternalLogProvider userLogProvider,
            ImmutableSet<OpenOption> openOptions,
            RecoveryStartupChecker recoveryStartupChecker)
            throws IOException {
        super(
                pageCache,
                storeFile,
                fileSystem,
                recoveryCollector,
                new RebuilderWrapper(rebuilder),
                readOnly,
                NAME,
                monitor,
                databaseName,
                maxCacheSize,
                userLogProvider,
                contextFactory,
                pageCacheTracer,
                openOptions,
                recoveryStartupChecker);
    }

    private static long nodeIdOf(CountsKey key) {
        return key.first();
    }

    private static int relationshipTypeOf(CountsKey key) {
        return (key.second() >>> 2) & MAX_RELATIONSHIP_TYPE_TOKEN_ID;
    }

    @Override
    protected SortedCountsChanges createCountChanges() {
        return new SortedCountsChanges(layout);
    }

    @Override
    public BlockDegreeUpdater updater(long txId, boolean isLast, CursorContext cursorContext) {
        CountUpdater updater = updaterImpl(txId, isLast, cursorContext);
        return updater != null ? new DegreeUpdater(updater) : BlockDegreeUpdater.NO_OP_UPDATER;
    }

    @Override
    public BlockDegreeUpdater recoveryUpdater(long txId, boolean isLast, CursorContext cursorContext) {
        return updater(txId, isLast, cursorContext);
    }

    @Override
    public BlockDegreeUpdater reverseRecoveryUpdater(long txId, CursorContext cursorContext) {
        return BlockDegreeUpdater.NO_OP_UPDATER;
    }

    @Override
    public BlockDegreeUpdater rollbackUpdater(long transactionId, CursorContext cursorContext) {
        return BlockDegreeUpdater.NO_OP_UPDATER;
    }

    @Override
    public BlockDegreeUpdater directParallelUpdater(CursorContext cursorContext) {
        return new DegreeUpdater(createDirectParallelUpdater(cursorContext));
    }

    @Override
    public void degrees(long nodeId, Degrees.Mutator degrees, CursorContext cursorContext) {
        CountsKey from = degreeKey(nodeId, 0, null);
        CountsKey toExclusive = degreeKey(nodeId + 1, 0, null);
        searchInTree(from, toExclusive, degrees, ALL_RELATIONSHIPS, cursorContext);
    }

    @Override
    public void degrees(
            long nodeId, Degrees.Mutator degrees, RelationshipSelection selection, CursorContext cursorContext) {
        if (selection.isTypeLimited()) {
            CountsKey from = degreeKey(nodeId, selection.lowestType(), null);
            CountsKey toExclusive = degreeKey(nodeId, selection.highestType() + 1, null);
            searchInTree(from, toExclusive, degrees, selection, cursorContext);
            return;
        }
        CountsKey from = degreeKey(nodeId, 0, null);
        CountsKey toExclusive = degreeKey(nodeId + 1, 0, null);
        searchInTree(from, toExclusive, degrees, selection, cursorContext);
    }

    private void searchInTree(
            CountsKey fromInclusive,
            CountsKey toExclusive,
            Degrees.Mutator degrees,
            RelationshipSelection selection,
            CursorContext cursorContext) {
        MutableSet<CountsKey> visited = Sets.mutable.empty();
        SortedCountsChanges changes = (SortedCountsChanges) this.changes;

        try (SortedCountsChanges.ChangesSeeker seek = changes.seek(fromInclusive, toExclusive)) {
            while (seek.next()) {
                CountsKey key = seek.key();
                visited.add(key);
                if (!addCount(relationshipTypeOf(key), directionOf(key), seek.unboxedValue(), degrees, selection)) {
                    return;
                }
            }
        }

        try (Seeker<CountsKey, CountsValue> seek = tree.seek(fromInclusive, toExclusive, cursorContext)) {
            while (seek.next()) {
                CountsKey key = seek.key();
                if (visited.contains(key)) {
                    continue;
                }
                if (!addCount(
                        relationshipTypeOf(key), directionOf(key), seek.value().count(), degrees, selection)) {
                    return;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean addCount(
            int type, RelationshipDirection dir, long count, Degrees.Mutator into, RelationshipSelection selection) {
        if (count > 0 && selection.test(type) && selection.test(dir)) {
            return switch (dir) {
                case OUTGOING -> into.add(type, count, 0, 0);
                case INCOMING -> into.add(type, 0, count, 0);
                case LOOP -> into.add(type, 0, 0, count);
            };
        }
        return true;
    }

    @Override
    public void accept(NodeDegreeVisitor visitor, CursorContext cursorContext) {
        visitAllCounts(
                (key, count) -> visitor.degree(nodeIdOf(key), relationshipTypeOf(key), directionOf(key), count),
                cursorContext);
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory, CursorContextFactory contextFactory, int numThreads) {
        return super.consistencyCheck(reporterFactory, contextFactory, numThreads);
    }

    record DegreeUpdater(CountUpdater actual) implements BlockDegreeUpdater, AutoCloseable {

        @Override
        public boolean increment(long nodeId, int relationshipType, RelationshipDirection direction, long delta) {
            return actual.increment(degreeKey(nodeId, relationshipType, direction), delta);
        }

        @Override
        public void close() {
            actual.close();
        }
    }

    public static void dump(
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            PrintStream out,
            String databaseName,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions)
            throws IOException {
        GBPTreeGenericCountsStore.dump(
                pageCache,
                fileSystem,
                storeFile,
                out,
                databaseName,
                NAME,
                contextFactory,
                pageCacheTracer,
                BlockGBPTreeRelationshipDegreesStore::keyToString,
                openOptions);
    }

    static CountsKey degreeKey(long nodeId, long relationshipType, RelationshipDirection direction) {
        assert nodeId <= BlockLimitations.MAX_NODE_ID : nodeId;
        assert relationshipType >= 0 && relationshipType <= MAX_RELATIONSHIP_TYPE_TOKEN_ID : relationshipType;
        int second = (int) (relationshipType << 2 | (direction != null ? direction.id() : 0));
        return new CountsKey(BlockGBPTreeRelationshipDegreesStore.TYPE_DEGREE, nodeId, second);
    }

    static String keyToString(CountsKey key) {
        if (key.type() == BlockGBPTreeRelationshipDegreesStore.TYPE_DEGREE) {
            return format(
                    "Degree[nodeId:%d, relationshipType:%s, direction:%s]",
                    nodeIdOf(key), relationshipTypeOf(key), directionOf(key));
        }
        throw new IllegalArgumentException("Unknown type " + key.type());
    }

    static RelationshipDirection directionOf(CountsKey key) {
        return RelationshipDirection.ofId((int) (key.second() & 3L));
    }

    private record RebuilderWrapper(BlockDegreesRebuilder rebuilder) implements Rebuilder {

        @Override
        public void rebuild(CountUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
            rebuilder.rebuild(new DegreeUpdater(updater), cursorContext, memoryTracker);
        }

        @Override
        public long lastCommittedTxId() {
            return rebuilder.lastCommittedTxId();
        }
    }
}
