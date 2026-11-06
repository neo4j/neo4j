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
package org.neo4j.internal.blockformat.limits;

import java.util.function.Supplier;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.kernel.extension.ExtensionFactory;
import org.neo4j.kernel.extension.ExtensionType;
import org.neo4j.kernel.extension.context.ExtensionContext;
import org.neo4j.kernel.impl.factory.DbmsInfo;
import org.neo4j.kernel.impl.store.stats.StoreEntityCounters;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.api.StorageEngineFactory;

/** Registers {@link CommunityEntityLimitListener} on block format databases when running community edition. */
@ServiceProvider
public class CommunityEntityLimitExtensionFactory
        extends ExtensionFactory<CommunityEntityLimitExtensionFactory.Dependencies> {
    static final byte BLOCK_STORAGE_ENGINE_FACTORY_ID = 2; // Must be matching the actual ID!

    public CommunityEntityLimitExtensionFactory() {
        super(ExtensionType.DATABASE, "COMMUNITY_BLOCK_LIMITS");
    }

    public interface Dependencies {
        GraphDatabaseAPI graphdatabaseAPI();

        StorageEngineFactory storageEngineFactory();

        DatabaseManagementService databaseManagementService();

        Supplier<StoreEntityCounters> storeEntityCounters();
    }

    @Override
    public Lifecycle newInstance(ExtensionContext context, Dependencies dependencies) {
        GraphDatabaseAPI db = dependencies.graphdatabaseAPI();
        boolean isCommunity = DbmsInfo.COMMUNITY.equals(context.dbmsInfo());

        boolean isSystem = db.databaseId().isSystemDatabase();
        boolean isBlock = dependencies.storageEngineFactory().id() == BLOCK_STORAGE_ENGINE_FACTORY_ID;
        if (isBlock && isCommunity && !isSystem) {
            DatabaseManagementService dbms = dependencies.databaseManagementService();
            var listener = new CommunityEntityLimitListener(dependencies.storeEntityCounters());
            return new LifecycleAdapter() {
                @Override
                public void start() {
                    dbms.registerTransactionEventListener(db.databaseName(), listener);
                }

                @Override
                public void stop() {
                    dbms.unregisterTransactionEventListener(db.databaseName(), listener);
                }
            };
        }
        return new LifecycleAdapter();
    }
}
