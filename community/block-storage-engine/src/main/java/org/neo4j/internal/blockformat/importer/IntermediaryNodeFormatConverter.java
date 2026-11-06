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

import static java.lang.String.format;
import static org.neo4j.internal.blockformat.importer.BatchNodeWorker.NodeEntityVisitor.batchedIdMapperGet;
import static org.neo4j.internal.blockformat.importer.IntermediaryRelationshipFormatConverter.asInputProperties;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.BatchedInputEntityVisitor;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.IOUtils;

class IntermediaryNodeFormatConverter extends BatchedInputEntityVisitor {
    private final NodesToImportLater.Writer updatesWriter;
    private final NodesToImportLater.Writer createsWriter;
    private final IdMapper.Getter idLookup;
    private final BlockBatchImporterLogic.BatchingTokens.Client labelTokens;
    private final BlockBatchImporterLogic.BatchingTokens.Client propertyKeyTokens;
    private final Collector badCollector;
    private final ProgressListener progress;

    IntermediaryNodeFormatConverter(
            int workerId,
            NodesToImportLater updates,
            NodesToImportLater creates,
            IdMapper idMapper,
            BlockBatchImporterLogic.BatchingTokens labelTokens,
            BlockBatchImporterLogic.BatchingTokens propertyKeyTokens,
            Collector badCollector,
            ProgressListener progress,
            Configuration importConfiguration) {
        super(importConfiguration.entityBatchSize());
        this.updatesWriter = updates.newWriter();
        this.createsWriter = creates.newWriter();
        this.idLookup = idMapper.newGetter(workerId);
        this.labelTokens = labelTokens.newClient();
        this.propertyKeyTokens = propertyKeyTokens.newClient();
        this.badCollector = badCollector;
        this.progress = progress.threadLocalReporter();
    }

    @Override
    protected void handle(InputEntity[] entities) throws IOException {
        List<Object> inputIds = new ArrayList<>();
        List<Group> groups = new ArrayList<>();
        for (var entity : entities) {
            var mode = entity.applicationMode();
            var properties = asInputProperties(entity, propertyKeyTokens);
            if (mode == ApplicationMode.CREATE) {
                createsWriter.write(
                        mode,
                        entity.objectId,
                        entity.idGroup,
                        entity.longId,
                        properties,
                        entity.labelIds(labelTokens::getOrCreateId),
                        IntSets.immutable.empty());
            } else if (!entity.hasLongId) {
                inputIds.add(entity.objectId);
                groups.add(entity.idGroup);
            }
        }
        if (!inputIds.isEmpty()) {
            batchedIdMapperGet(entities, inputIds, groups, idLookup, badCollector);
            for (var entity : entities) {
                if (entity == null || entity.applicationMode == ApplicationMode.CREATE) {
                    continue;
                }

                var mode = entity.applicationMode();
                if (entity.hasLongId) {
                    updatesWriter.write(
                            mode,
                            entity.objectId,
                            entity.idGroup,
                            entity.longId,
                            asInputProperties(entity, propertyKeyTokens),
                            entity.labelIds(labelTokens::getOrCreateId),
                            entity.removedLabelIds(labelTokens::get));
                } else {
                    badCollector.collectOtherNodeViolation(Collector.standardisedErrorMessage(
                            "Couldn't find node",
                            entity.sourceDescription,
                            entity.lineNumber,
                            format("Id:%s in group:%s", entity.objectId, entity.idGroup)));
                }
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(super::close, idLookup, updatesWriter, createsWriter, progress);
    }
}
