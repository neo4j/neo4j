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
package org.neo4j.dbms.database;

import org.neo4j.configuration.Config;

/**
 * Describes the version scheme of those system components that needs versioning.
 * Also keeps track of the current versions and for which versions runtime and migration are supported.
 */
public interface ComponentVersion {
    SystemGraphComponent.Name SECURITY_USER_COMPONENT = new SystemGraphComponent.Name("security-users");
    SystemGraphComponent.Name SECURITY_PRIVILEGE_COMPONENT = new SystemGraphComponent.Name("security-privileges");
    SystemGraphComponent.Name DBMS_RUNTIME_COMPONENT = new SystemGraphComponent.Name("dbms-runtime");
    SystemGraphComponent.Name TOPOLOGY_GRAPH_COMPONENT = new SystemGraphComponent.Name("topology-graph");
    SystemGraphComponent.Name COMMUNITY_TOPOLOGY_GRAPH_COMPONENT =
            new SystemGraphComponent.Name("community-topology-graph");
    SystemGraphComponent.Name MULTI_DATABASE_COMPONENT = new SystemGraphComponent.Name("multi-database");
    SystemGraphComponent.Name DISCOVERY_COMPONENT = new SystemGraphComponent.Name("cluster-discovery");
    SystemGraphComponent.Name SEED_SYNCING_COMPONENT = new SystemGraphComponent.Name("seed-syncing");
    SystemGraphComponent.Name FLEET_MANAGEMENT_COMPONENT = new SystemGraphComponent.Name("fleet-management");
    SystemGraphComponent.Name SECRET_MANAGER_COMPONENT = new SystemGraphComponent.Name("secret-manager");

    /**
     * Get the version of the component. Component versions are expected to be ordered and the oldest version is 0.
     *
     * @return int representation of the component.
     */
    int getVersion();

    /**
     * @return Name of the component, will be used as a property on the Version node.
     */
    SystemGraphComponent.Name getComponentName();

    String getDescription();

    boolean isCurrent(Config config);

    boolean migrationSupported();

    boolean runtimeSupported();

    default boolean isGreaterThan(ComponentVersion other) {
        return this.getVersion() > other.getVersion();
    }

    class Neo4jVersions {
        public static final String VERSION_40 = "Neo4j 4.0";
        public static final String VERSION_41D1 = "Neo4j 4.1.0-Drop01";
        public static final String VERSION_41 = "Neo4j 4.1";
        public static final String VERSION_42D4 = "Neo4j 4.2.0-Drop04";
        public static final String VERSION_42D6 = "Neo4j 4.2.0-Drop06";
        public static final String VERSION_42D7 = "Neo4j 4.2.0-Drop07";
        public static final String VERSION_42 = "Neo4j 4.2.0";
        public static final String VERSION_42P1 = "Neo4j 4.2.1";
        public static final String VERSION_43D1 = "Neo4j 4.3.0-Drop01";
        public static final String VERSION_43D2 = "Neo4j 4.3.0-Drop02";
        public static final String VERSION_43D3 = "Neo4j 4.3.0-Drop03";
        public static final String VERSION_43D4 = "Neo4j 4.3.0-Drop04";
        public static final String VERSION_44 = "Neo4j 4.4";
        public static final String VERSION_44P7 = "Neo4j 4.4.7";
        public static final String VERSION_50D6 = "Neo4j 5.0.0-Drop06";
        public static final String VERSION_50 = "Neo4j 5.0";
        public static final String VERSION_57 = "Neo4j 5.7";
        public static final String VERSION_58 = "Neo4j 5.8";
        public static final String VERSION_59 = "Neo4j 5.9";
        public static final String VERSION_510 = "Neo4j 5.10";
        public static final String VERSION_511 = "Neo4j 5.11";
        public static final String VERSION_512 = "Neo4j 5.12";
        public static final String VERSION_513 = "Neo4j 5.13";
        public static final String VERSION_514 = "Neo4j 5.14";
        public static final String VERSION_515 = "Neo4j 5.15";
        public static final String VERSION_516 = "Neo4j 5.16";
        public static final String VERSION_518 = "Neo4j 5.18";
        public static final String VERSION_519 = "Neo4j 5.19";
        public static final String VERSION_520 = "Neo4j 5.20";
        public static final String VERSION_521 = "Neo4j 5.21";
        public static final String VERSION_522 = "Neo4j 5.22";
        public static final String VERSION_523 = "Neo4j 5.23";
        public static final String VERSION_525 = "Neo4j 5.25";
        public static final String VERSION_526 = "Neo4j 5.26";
        public static final String VERSION_202502 = "Neo4j 2025.02";
        public static final String VERSION_202503 = "Neo4j 2025.03";
        public static final String VERSION_202504 = "Neo4j 2025.04";
        public static final String VERSION_202505 = "Neo4j 2025.05";
        public static final String VERSION_202506 = "Neo4j 2025.06";
        public static final String VERSION_202507 = "Neo4j 2025.07";
        public static final String VERSION_202508 = "Neo4j 2025.08";
        public static final String VERSION_202509 = "Neo4j 2025.09";
        public static final String VERSION_202510 = "Neo4j 2025.10";
        public static final String VERSION_202511 = "Neo4j 2025.11";
        public static final String VERSION_202512 = "Neo4j 2025.12";
        public static final String VERSION_202601 = "Neo4j 2026.01";
        public static final String VERSION_202602 = "Neo4j 2026.02";
        public static final String VERSION_202606 = "Neo4j 2026.06";
        public static final String VERSION_202607 = "Neo4j 2026.07";
        public static final String VERSION_202608 = "Neo4j 2026.08";
        public static final String VERSION_202610 = "Neo4j 2026.10";
        public static final String VERSION_202611 = "Neo4j 2026.11";
    }
}
