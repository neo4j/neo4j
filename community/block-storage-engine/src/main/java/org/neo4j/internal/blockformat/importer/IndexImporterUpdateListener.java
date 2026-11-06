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
package org.neo4j.internal.blockformat.importer;

import java.io.Closeable;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;

/**
 * A simpler {@link IndexUpdatesListener} that simply wraps an {@link IndexImporter.Writer} and applies
 * token lookup index updates and other index updates during import.
 */
public class IndexImporterUpdateListener implements IndexUpdatesListener, Closeable {
    private final IndexImporter.Writer labelLookupIndexWriter;
    private final IndexImporter.Writer relationshipTypeLookupIndexWriter;
    private final SchemaMonitor nodeSchemaMonitor;
    private final SchemaMonitor relationshipSchemaMonitor;

    public IndexImporterUpdateListener(
            IndexImporter.Writer labelLookupIndexImporter,
            IndexImporter.Writer relationshipTypeLookupIndexImporter,
            SchemaMonitor schemaMonitor) {
        this(labelLookupIndexImporter, relationshipTypeLookupIndexImporter, schemaMonitor, schemaMonitor);
    }

    public IndexImporterUpdateListener(
            IndexImporter.Writer labelLookupIndexImporter,
            IndexImporter.Writer relationshipTypeLookupIndexImporter,
            SchemaMonitor nodeSchemaMonitor,
            SchemaMonitor relationshipSchemaMonitor) {
        this.labelLookupIndexWriter = labelLookupIndexImporter;
        this.relationshipTypeLookupIndexWriter = relationshipTypeLookupIndexImporter;
        this.nodeSchemaMonitor = nodeSchemaMonitor;
        this.relationshipSchemaMonitor = relationshipSchemaMonitor;
    }

    @Override
    public void indexUpdate(IndexEntryUpdate update) {
        if (update instanceof TokenIndexEntryUpdate tokenUpdate) {
            var writer =
                    switch (tokenUpdate.indexKey().schema().entityType()) {
                        case NODE -> labelLookupIndexWriter;
                        case RELATIONSHIP -> relationshipTypeLookupIndexWriter;
                    };
            writer.change(tokenUpdate.getEntityId(), tokenUpdate.removed(), tokenUpdate.added());
        } else {
            var monitor =
                    switch (update.indexKey().schema().entityType()) {
                        case NODE -> nodeSchemaMonitor;
                        case RELATIONSHIP -> relationshipSchemaMonitor;
                    };
            monitor.indexUpdate(update);
        }
    }

    // These methods below are called by the BlockTransactionApplier and are part of the contract how
    // it uses a IndexUpdatesListener, but it's not relevant for us in the importer case.

    @Override
    public void applyAsync() {}

    @Override
    public void close() {}
}
