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
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.util.List;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralPageCacheExtension
class BlockStorageEngineCountCommandsTest {
    private static final int LABEL = 1;
    private static final int TYPE = 2;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    private final LifeSupport life = new LifeSupport();
    private BlockStorageEngine storageEngine;
    private CommandCreationContext context;
    private StoreCursors storeCursors;
    private StorageReader reader;

    @AfterEach
    void stop() {
        IOUtils.closeAllUnchecked(context, storeCursors, reader);
        life.shutdown();
    }

    @Test
    void shouldEmitTotalsOnlyInFinalChunk() throws Exception {
        start(true);
        beginTransaction();
        var first = chunk(false, (target, context, cursors) -> createNodes(target, context, 3, LABEL));
        var second = chunk(false, (target, context, cursors) -> {
            var nodes = createNodes(target, context, 2);
            createRelationship(target, context, nodes[0], nodes[1]);
        });
        var last = chunk(true, (target, context, cursors) -> createNodes(target, context, 1));

        assertThat(nodeCounts(first, ANY_LABEL)).isEmpty();
        assertThat(nodeCounts(first, LABEL)).containsExactly(3L);
        assertThat(nodeCounts(second, ANY_LABEL)).isEmpty();
        assertThat(relationshipCounts(second, ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL))
                .isEmpty();
        assertThat(relationshipCounts(second, ANY_LABEL, TYPE, ANY_LABEL)).containsExactly(1L);
        assertThat(nodeCounts(last, ANY_LABEL)).containsExactly(6L);
        assertThat(relationshipCounts(last, ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL))
                .containsExactly(1L);
    }

    @Test
    void shouldEmitTotalsInEmptyFinalChunk() throws Exception {
        start(true);
        beginTransaction();
        var first = chunk(false, (target, context, cursors) -> createNodes(target, context, 2));
        var second = chunk(false, (target, context, cursors) -> createNodes(target, context, 1));
        var last = chunk(true, (target, context, cursors) -> {});

        assertThat(nodeCounts(first, ANY_LABEL)).isEmpty();
        assertThat(nodeCounts(second, ANY_LABEL)).isEmpty();
        assertThat(nodeCounts(last, ANY_LABEL)).containsExactly(3L);
    }

    @Test
    void shouldNotEmitTotalsThatCancelOut() throws Exception {
        start(true);
        var existing = new long[2];
        BlockStorageEngineForTest.createAndApplyTransaction(storageEngine, (target, context, cursors) -> {
            var nodes = createNodes(target, context, 2);
            System.arraycopy(nodes, 0, existing, 0, nodes.length);
        });
        beginTransaction();
        var first = chunk(false, (target, context, cursors) -> createNodes(target, context, 2));
        var last = chunk(true, (target, context, cursors) -> {
            for (long node : existing) {
                target.visitDeletedNode(node);
            }
        });

        assertThat(nodeCounts(first, ANY_LABEL)).isEmpty();
        assertThat(nodeCounts(last, ANY_LABEL)).isEmpty();
    }

    @Test
    void shouldStartFromZeroAfterRollback() throws Exception {
        start(true);
        beginTransaction();
        chunk(false, (target, context, cursors) -> createNodes(target, context, 2));
        beginTransaction();
        var last = chunk(true, (target, context, cursors) -> createNodes(target, context, 1));

        assertThat(nodeCounts(last, ANY_LABEL)).containsExactly(1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldEmitTotalsOfSingleChunkTransaction(boolean multiVersion) throws Exception {
        start(multiVersion);
        beginTransaction();
        var commands = chunk(true, (target, context, cursors) -> {
            var nodes = createNodes(target, context, 2);
            createRelationship(target, context, nodes[0], nodes[1]);
        });

        assertThat(nodeCounts(commands, ANY_LABEL)).containsExactly(2L);
        assertThat(relationshipCounts(commands, ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL))
                .containsExactly(1L);
        assertThat(relationshipCounts(commands, ANY_LABEL, TYPE, ANY_LABEL)).containsExactly(1L);
    }

    @Test
    void shouldEmitTotalsPerChunkWithoutMultiVersion() throws Exception {
        start(false);
        beginTransaction();
        var first = chunk(false, (target, context, cursors) -> createNodes(target, context, 2));
        var last = chunk(true, (target, context, cursors) -> createNodes(target, context, 1));

        assertThat(nodeCounts(first, ANY_LABEL)).containsExactly(2L);
        assertThat(nodeCounts(last, ANY_LABEL)).containsExactly(1L);
    }

    private void start(boolean multiVersion) throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        var builder = new BlockStorageEngineForTest.Builder(fs, layout, pageCache);
        storageEngine = life.add((multiVersion ? builder.multiVersion() : builder).build());
        life.start();
        context = storageEngine.newCommandCreationContext(false, INSTANCE);
        storeCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
        reader = storageEngine.newReader();
    }

    private void beginTransaction() {
        context.initialize(
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER,
                NULL_CONTEXT,
                storeCursors,
                CommandCreationContext.NO_TRANSACTION_SEQUENCE_NUMBER,
                CommandCreationContext.NO_STARTTIME_OF_OLDEST_TRANSACTION,
                ResourceLocker.IGNORE,
                () -> LockTracer.NONE);
    }

    private List<StorageCommand> chunk(boolean finalChunk, BlockStorageEngineForTest.TransactionContext data)
            throws KernelException {
        var state =
                new StubReadableTransactionState(visitor -> data.accept(visitor, context, storeCursors), finalChunk);
        return storageEngine.createCommands(
                state,
                reader,
                context,
                LockTracer.NONE,
                TxStateVisitor.NO_DECORATION,
                NULL_CONTEXT,
                storeCursors,
                INSTANCE);
    }

    private static long[] createNodes(TxStateVisitor target, CommandCreationContext context, int count, int... labels)
            throws ConstraintValidationException {
        var nodes = new long[count];
        for (int i = 0; i < count; i++) {
            nodes[i] = context.reserveNode();
            target.visitCreatedNode(nodes[i]);
            if (labels.length > 0) {
                target.visitNodeLabelChanges(nodes[i], IntSets.immutable.of(labels), IntSets.immutable.empty());
            }
        }
        return nodes;
    }

    private static void createRelationship(
            TxStateVisitor target, CommandCreationContext context, long startNode, long endNode)
            throws ConstraintValidationException {
        long id = context.reserveRelationship(startNode, endNode, TYPE, true, true);
        target.visitRelationshipModifications(
                FlatRelationshipModifications.creations(new RelationshipData(id, TYPE, startNode, endNode)));
    }

    private static List<Long> nodeCounts(List<StorageCommand> commands, int labelId) {
        return commands.stream()
                .<Long>mapMulti((command, counts) -> {
                    if (command instanceof BlockCommand.NodeCount node && node.labelId == labelId) {
                        counts.accept(node.count);
                    }
                })
                .toList();
    }

    private static List<Long> relationshipCounts(
            List<StorageCommand> commands, int startLabelId, int typeId, int endLabelId) {
        return commands.stream()
                .<Long>mapMulti((command, counts) -> {
                    if (command instanceof BlockCommand.RelationshipCount relationship
                            && relationship.startLabelId == startLabelId
                            && relationship.typeId == typeId
                            && relationship.endLabelId == endLabelId) {
                        counts.accept(relationship.count);
                    }
                })
                .toList();
    }
}
