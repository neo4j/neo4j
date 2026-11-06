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

import java.util.Optional;
import org.neo4j.configuration.Config;
import org.neo4j.storageengine.api.StoreVersion;
import org.neo4j.storageengine.api.StoreVersionUserStringProvider;
import org.neo4j.storageengine.api.format.Capability;
import org.neo4j.storageengine.api.format.CapabilityType;

public class BlockStoreVersion implements StoreVersion {
    public static final String DEFAULT_NAME = "block";
    public static final String MVCC_NAME = "multiversion_block";

    private final String formatName;
    private final int majorVersion;
    private final int minorVersion;
    private final boolean onlyForMigration;
    private final String introductionVersion;
    private final BlockLayoutVersion layoutVersion;
    private final boolean multiVersioned;

    public BlockStoreVersion(
            BlockLayoutVersion layoutVersion,
            byte formatVersion,
            boolean onlyForMigration,
            String introductionVersion) {
        this(DEFAULT_NAME, layoutVersion, formatVersion, onlyForMigration, introductionVersion, false);
    }

    public BlockStoreVersion(
            String formatName,
            BlockLayoutVersion layoutVersion,
            byte formatVersion,
            boolean onlyForMigration,
            String introductionVersion,
            boolean multiVersioned) {
        this.layoutVersion = layoutVersion;
        this.formatName = formatName;
        this.majorVersion = layoutVersion.majorVersion();
        this.minorVersion = formatVersion;
        this.onlyForMigration = onlyForMigration;
        this.introductionVersion = introductionVersion;
        this.multiVersioned = multiVersioned;
    }

    @Override
    public boolean hasCapability(Capability capability) {
        // There are only record format capabilities right now - none of those applies here
        return false;
    }

    @Override
    public boolean hasCompatibleCapabilities(StoreVersion otherVersion, CapabilityType type) {
        return true;
    }

    @Override
    public String introductionNeo4jVersion() {
        return introductionVersion;
    }

    @Override
    public Optional<StoreVersion> successorStoreVersion(Config config) {
        return Optional.empty();
    }

    @Override
    public String formatName() {
        return formatName;
    }

    @Override
    public boolean onlyForMigration() {
        return onlyForMigration;
    }

    public int majorVersion() {
        return majorVersion;
    }

    public int minorVersion() {
        return minorVersion;
    }

    public BlockLayoutVersion layoutVersion() {
        return layoutVersion;
    }

    @Override
    public String getStoreVersionUserString() {
        return StoreVersionUserStringProvider.formatVersion(
                storageEngineFactoryName(), formatName, majorVersion, minorVersion);
    }

    public boolean isMultiVersioned() {
        return multiVersioned;
    }

    @Override
    public String toString() {
        return getStoreVersionUserString();
    }

    protected String storageEngineFactoryName() {
        return BlockStorageEngineFactory.NAME;
    }
}
