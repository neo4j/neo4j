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

import java.util.UUID;
import org.neo4j.internal.blockformat.metadata.BaseGBPTreeStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeMetaDataStore;
import org.neo4j.internal.diagnostics.DiagnosticsLogger;
import org.neo4j.internal.diagnostics.DiagnosticsProvider;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.storageengine.api.ExternalStoreId;
import org.neo4j.storageengine.util.StoreIdDecodeUtils;

class Diagnostics {
    private Diagnostics() {}

    static class Id implements DiagnosticsProvider {
        private final Stores stores;

        Id(Stores stores) {
            this.stores = stores;
        }

        @Override
        public String getDiagnosticsName() {
            return "Id usage";
        }

        @Override
        public void dump(DiagnosticsLogger logger) {
            logger.log(idGeneratorLogMessage(stores.x1Store));
            logger.log(idGeneratorLogMessage(stores.dynamicNodeStore));
            logger.log(idGeneratorLogMessage(stores.dynamicRelationshipStore));
            logger.log(idGeneratorLogMessage(stores.bigPropertyValueStore));
            logger.log(idGeneratorLogMessage(stores.relationshipIdMapStore));

            logger.log(idGeneratorLogMessage(stores.labelTokenStore));
            logger.log(idGeneratorLogMessage(stores.propertyKeyTokenStore));
            logger.log(idGeneratorLogMessage(stores.relationshipTypeTokenStore));
        }

        private String idGeneratorLogMessage(BareBoneSingleFileStore store) {
            return idGeneratorLogMessage(store.storeFile, store.idGenerator());
        }

        private String idGeneratorLogMessage(BaseGBPTreeStore<?, ?> store) {
            return idGeneratorLogMessage(store.storeFile(), store.idGenerator());
        }

        private String idGeneratorLogMessage(StoreFile storeFile, IdGenerator idGenerator) {
            return String.format(
                    "%s[%s]: used=%s high=%s",
                    idGenerator.idType(),
                    storeFile.storeBaseFileName(),
                    idGenerator.getHighId(),
                    idGenerator.getHighestPossibleIdInUse());
        }
    }

    static class Metadata implements DiagnosticsProvider {
        private final GBPTreeMetaDataStore metaDataStore;

        Metadata(Stores stores) {
            this.metaDataStore = stores.metaDataStore;
        }

        @Override
        public String getDiagnosticsName() {
            return "Metadata";
        }

        @Override
        public void dump(DiagnosticsLogger logger) {
            logger.log(fieldToString("STORE ID", metaDataStore.getStoreId().toString(), "Store ID"));

            String externalId = StoreIdDecodeUtils.decodeId(metaDataStore);

            logger.log(fieldToString("EXTERNAL_STORE_UUID", externalId, ExternalStoreId.DESCRIPTION));
            logger.log(fieldToString(
                    "DATABASE_ID",
                    metaDataStore
                            .getDatabaseIdUuid(CursorContext.NULL_CONTEXT)
                            .map(UUID::toString)
                            .orElse("NOT PRESENT"),
                    "The last used DatabaseId for this database"));
        }

        private String fieldToString(String name, String fieldStr, String description) {
            return String.format("%s (%s): %s", name, description, fieldStr);
        }
    }
}
