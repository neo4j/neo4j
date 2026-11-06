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
package org.neo4j.internal.blockformat.consistency;

import java.io.IOException;
import org.neo4j.function.ThrowingAction;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SchemaType;
import org.neo4j.internal.kernel.api.InternalIndexState;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.index.IndexDirectoryStructure;
import org.neo4j.kernel.impl.index.schema.IndexFiles;
import org.neo4j.kernel.impl.index.schema.NativeIndexHeaderWriter;
import org.neo4j.kernel.impl.index.schema.NativeIndexPopulator;
import org.neo4j.logging.Level;

class BlockIndexStructureConsistencyCheckerIT extends BlockConsistencyCheckerBaseIT {
    @ConsistentDatabaseTest
    final void indexOnline() {
        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(labelSupplier.get()).on(propKeySupplier.get()));
        }
    }

    @ConsistentDatabaseWithWarningsTest
    final void indexNotOnlineIsConsistentWithWarning() throws Exception {
        final IndexDescriptor notOnlineIndex;
        final ThrowingAction<IOException> overwriteHeader;

        try (var context = new Context()) {
            notOnlineIndex = createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(labelSupplier.get())
                            .on(propKeySupplier.get())
                            .withIndexType(IndexType.RANGE));

            // when dbms is offline, overwrite the header to indicate failure
            final var indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                            layout.databaseDirectory())
                    .forProvider(notOnlineIndex.getIndexProvider());
            final var indexFiles = new IndexFiles(fileSystem, indexDirectoryStructure, notOnlineIndex.getId());
            final var stateWriter = new NativeIndexHeaderWriter(NativeIndexPopulator.BYTE_FAILED, null);
            overwriteHeader = () -> GBPTree.overwriteHeader(
                    pageCache,
                    indexFiles.getStoreFile(),
                    stateWriter,
                    layout.getDatabaseName(),
                    CursorContext.NULL_CONTEXT,
                    context.stores().openOptions);
        }

        overwriteHeader.apply();

        try (var assertions = expectedWarnings()) {
            assertions
                    .assertWarning()
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    SchemaType.toString(notOnlineIndex),
                                    "is currently not",
                                    InternalIndexState.ONLINE.name()));
        }
    }
}
