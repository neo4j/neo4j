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
package org.neo4j.udc;

import static org.neo4j.cypher.internal.frontend.phases.SyntaxUsageMetricKey.LOAD_CSV;
import static org.neo4j.cypher.internal.frontend.phases.SyntaxUsageMetricKey.LOAD_CSV_CALL_IN_TX;
import static org.neo4j.cypher.internal.frontend.phases.SyntaxUsageMetricKey.LOAD_CSV_CALL_IN_TX_CONCURRENT;

import java.util.Map;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.cypher.internal.frontend.phases.InternalUsageStats;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.InternalLog;

@ServiceProvider
public class CypherUDC implements UserDataCollectorSource {

    public static final String LOAD_CSV_FIELD = "loadCsv";
    public static final String LOAD_CSV_CALL_IN_TRANSACTIONS_FIELD = "loadCsvCallInTransactions";
    public static final String LOAD_CSV_CALL_IN_CONCURRENT_TRANSACTIONS_FIELD = "loadCsvCallInConcurrentTransactions";

    @Override
    public Map<String, String> getData(
            DatabaseManagementService databaseManagementService,
            FileSystemAbstraction fs,
            Config config,
            InternalLog log) {
        GraphDatabaseAPI systemDatabase =
                (GraphDatabaseAPI) databaseManagementService.database(GraphDatabaseSettings.SYSTEM_DATABASE_NAME);
        DependencyResolver systemDependencies = systemDatabase.getDependencyResolver();

        try {
            InternalUsageStats usageStats = systemDependencies.resolveDependency(InternalUsageStats.class);
            return Map.of(
                    LOAD_CSV_FIELD, String.valueOf(usageStats.getSyntaxUsageCount(LOAD_CSV)),
                    LOAD_CSV_CALL_IN_TRANSACTIONS_FIELD,
                            String.valueOf(usageStats.getSyntaxUsageCount(LOAD_CSV_CALL_IN_TX)),
                    LOAD_CSV_CALL_IN_CONCURRENT_TRANSACTIONS_FIELD,
                            String.valueOf(usageStats.getSyntaxUsageCount(LOAD_CSV_CALL_IN_TX_CONCURRENT)));
        } catch (Exception e) {
            return Map.of();
        }
    }
}
