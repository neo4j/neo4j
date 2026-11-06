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

import static org.neo4j.internal.blockformat.importer.BatchRelationshipsWorker.RelationshipEntityVisitor.resolveStartEndNodeIds;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.io.IOException;
import java.util.Iterator;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.BatchedInputEntityVisitor;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.batchimport.input.InputEntity.Property;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRWriterFactory;
import org.neo4j.internal.helpers.collection.PrefetchingIterator;
import org.neo4j.io.IOUtils;
import org.neo4j.values.storable.Values;

/**
 * Visits relationship input from an {@link org.neo4j.batchimport.api.InputIterator}
 * and writes it to a {@link RelationshipsIRWriter}.
 */
class IntermediaryRelationshipFormatConverter extends BatchedInputEntityVisitor {
    private final RelationshipsIRWriter writer;
    private final IdMapper.Getter idLookup;
    private final BlockBatchImporterLogic.BatchingTokens.Client typeTokens;
    private final BlockBatchImporterLogic.BatchingTokens.Client propertyKeyTokens;
    private final Collector badCollector;

    IntermediaryRelationshipFormatConverter(
            int workerId,
            RelationshipsIRWriterFactory irWriterFactory,
            IdMapper idMapper,
            BlockBatchImporterLogic.BatchingTokens typeTokens,
            BlockBatchImporterLogic.BatchingTokens propertyKeyTokens,
            Collector badCollector,
            Configuration importConfiguration) {
        super(importConfiguration.entityBatchSize());
        this.writer = irWriterFactory.newWriter();
        this.idLookup = idMapper.newGetter(workerId);
        this.typeTokens = typeTokens.newClient();
        this.propertyKeyTokens = propertyKeyTokens.newClient();
        this.badCollector = badCollector;
    }

    @Override
    protected void handle(InputEntity[] entities) throws IOException {
        resolveStartEndNodeIds(entities, idLookup, this::reportOnRelationship);

        for (int i = 0; i < entities.length; i++) {
            InputEntity entity = entities[i];
            if (entity == null || !entity.hasLongStartId || !entity.hasLongEndId) {
                continue;
            }
            if (!hasValidType(entity)) {
                reportOnRelationship(entity);
                entities[i] = null;
                continue;
            }
            long startNode = entity.longStartId;
            long endNode = entity.longEndId;
            int type = entity.hasIntType ? entity.intType : typeTokens.getOrCreateId(entity.stringType);
            long relationshipId = entity.hasLongId ? entity.longId : BlockConstants.NULL;
            var mode = entity.applicationMode();
            var encodedProperties = entity.encodedProperties;
            if (encodedProperties != null) {
                writer.writeFinal(
                        mode, startNode, endNode, type, relationshipId, encodedProperties, entity.propertiesOffloaded);
            } else {
                writer.writeInitial(
                        mode, startNode, endNode, type, relationshipId, asInputProperties(entity, propertyKeyTokens));
            }
        }
    }

    private static boolean hasValidType(InputEntity entity) {
        return entity.hasIntType ? entity.intType != NO_TOKEN : entity.stringType != null;
    }

    private void reportOnRelationship(InputEntity entity) {
        reportBadRelationship(badCollector, entity);
    }

    static void reportBadRelationship(Collector badCollector, InputEntity entity) {
        Object startNodeToReport = entity.objectStartId != null ? entity.objectStartId : entity.longStartId;
        Object endNodeToReport = entity.objectEndId != null ? entity.objectEndId : entity.longEndId;
        badCollector.collectBadRelationship(
                startNodeToReport,
                entity.startIdGroup,
                entity.stringType,
                endNodeToReport,
                entity.endIdGroup,
                null,
                entity.sourceDescription,
                entity.lineNumber);
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(super::close, idLookup, writer);
    }

    static Iterable<InputProperty> asInputProperties(
            InputEntity entity, BlockBatchImporterLogic.BatchingTokens.Client propertyKeyTokens) {
        return () -> new PrefetchingIterator<>() {
            private final Iterator<Property> propertiesIterator = entity.properties.iterator();
            private final Iterator<String> removedPropertiesIterator = entity.removedProperties.iterator();

            @Override
            protected InputProperty fetchNextOrNull() {
                if (propertiesIterator.hasNext()) {
                    var property = propertiesIterator.next();
                    int key = propertyKeyTokens.getOrCreateId(property.keyName());
                    return new InputProperty(key, property.asValue(), property.identifier());
                }
                while (removedPropertiesIterator.hasNext()) {
                    var property = removedPropertiesIterator.next();
                    int key = propertyKeyTokens.get(property);
                    if (key != NO_TOKEN) {
                        return new InputProperty(key, Values.NO_VALUE, false);
                    }
                }
                return null;
            }
        };
    }
}
