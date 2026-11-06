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

import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.ToIntFunction;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper.Getter;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.util.VisibleForTesting;

/**
 * Second step of the resumable import logic. Reads the relationship input and writes the RelationshipsIR structure.
 */
class RelationshipsIRWritingStep {

    private final Stores stores;
    private final Input input;
    private final IdMapper idMapper;
    private final Configuration importConfiguration;
    private final Collector badCollector;
    private final LogMetadataProvider logMetadataProvider;
    private final CursorContextFactory contextFactory;
    private final ResumableStateAccessor resumableStateAccessor;
    private final DetailedProgressReportBase detailedProgressReport;

    RelationshipsIRWritingStep(
            Stores stores,
            Input input,
            IdMapper idMapper,
            Configuration importConfiguration,
            Collector badCollector,
            LogMetadataProvider logMetadataProvider,
            CursorContextFactory contextFactory,
            ResumableStateAccessor resumableStateAccessor,
            DetailedProgressReportBase detailedProgressReport) {
        this.stores = stores;
        this.input = input;
        this.idMapper = idMapper;
        this.importConfiguration = importConfiguration;
        this.badCollector = badCollector;
        this.logMetadataProvider = logMetadataProvider;
        this.contextFactory = contextFactory;
        this.resumableStateAccessor = resumableStateAccessor;
        this.detailedProgressReport = detailedProgressReport;
    }

    /**
     * Reads the relationship input and writes the RelationshipsIR structure.
     */
    void writeIR(RelationshipsIR relationshipsIR, ProgressListener progressListener) throws IOException {
        ResumableImportCheckpoint.Resumer resumer = ResumableImportCheckpoint.resumer(resumableStateAccessor);
        ResumableImportCheckpoint.Step lastCompletedStep = resumer.getLastCompletedStep();
        if (ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING.isCompletedBy(lastCompletedStep)) {
            resumer.resume(relationshipsIR);
        } else {
            relationshipsIR.resumeFromStart();

            detailedProgressReport.relationshipRangeDivisionTimer().start();
            try (InputIterator relationships = input.relationships(badCollector).iterator()) {
                BlockImportLogicHelpers.writeRelationships(
                        relationships,
                        relationshipsIR,
                        progressListener,
                        1,
                        idMapper,
                        tokens(stores.relationshipTypeTokenStore),
                        tokens(stores.propertyKeyTokenStore),
                        badCollector,
                        importConfiguration);
            }

            // capture sync boundary after all the initial-pass relationships, i.e. for the relationship going in the
            // direction based off the lowest node ID from source/target
            // all initial-pass relationships should be processed before the final-pass ones (i.e. in the opposite
            // direction) as this is when the relationship ID is generated
            relationshipsIR.onAllInitialPhasesComplete();

            // Checkpoint to persist the relationship type and property key tokens.
            try (CursorContext context = contextFactory.create("writeRelationshipsIR")) {
                stores.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
            }

            // End the timer before the checkpoint so that the checkpoint holds the final duration
            detailedProgressReport.relationshipRangeDivisionTimer().end();
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING,
                    resumableStateAccessor,
                    badCollector,
                    relationshipsIR,
                    detailedProgressReport);
        }
    }

    @VisibleForTesting
    protected Getter idGetter() {
        return idMapper.newGetter();
    }

    static List<StorageProperty> propertiesKeyValues(InputEntity entity, ToIntFunction<String> propertyKeyLookup) {
        var properties = entity.properties;
        if (properties.isEmpty()) {
            return Collections.emptyList();
        }

        var keyedProps = new ArrayList<StorageProperty>(properties.size());
        for (var property : properties) {
            int key = propertyKeyLookup.applyAsInt(property.keyName());
            keyedProps.add(new PropertyKeyValue(key, property.asValue()));
        }
        return keyedProps;
    }

    private BatchingTokens tokens(GBPTreeTokenStore store) {
        return new BatchingTokens(store, logMetadataProvider.kernelVersion(), contextFactory);
    }
}
