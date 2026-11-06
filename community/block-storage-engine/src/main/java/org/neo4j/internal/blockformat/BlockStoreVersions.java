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

import static java.util.Comparator.comparingInt;

import java.util.Arrays;
import java.util.Optional;
import org.neo4j.storageengine.api.StoreVersionIdentifier;

/**
 * All known block storage versions are collected here.
 */
public class BlockStoreVersions {
    @SuppressWarnings("unused") // Just for history
    public static final BlockStoreVersion BLOCK_V5_9 = new BlockStoreVersion(
            new BlockLayoutVersion.UnknownVersion(-1),
            BlockFormatVersion.UNKNOWN.versionByte,
            true,
            "5.9.0"); // Never released

    @SuppressWarnings("unused") // Just for history
    public static final BlockStoreVersion BLOCK_V5_10 = new BlockStoreVersion(
            new BlockLayoutVersion.UnknownVersion(-2),
            BlockFormatVersion.V1.versionByte,
            true,
            "5.10.0"); // Not supported anymore

    public static final BlockStoreVersion BLOCK_V5_14 =
            new BlockStoreVersion(BlockLayoutVersion_V1.INSTANCE, BlockFormatVersion.V1.versionByte, false, "5.14.0");

    public static final BlockStoreVersions INSTANCE = new BlockStoreVersions(BLOCK_V5_14);
    public final BlockStoreVersion[] knownFormats;

    public BlockStoreVersions(BlockStoreVersion... knownFormats) {
        assert knownFormats != null;
        assert knownFormats.length > 0;
        this.knownFormats = knownFormats;
    }

    public Optional<BlockStoreVersion> findStoreVersion(StoreVersionIdentifier storeVersionIdentifier) {
        BlockStoreVersion foundVersion = null;
        for (BlockStoreVersion possibleVersion : knownFormats) {
            if (possibleVersion.majorVersion() == storeVersionIdentifier.getMajorVersion()
                    && possibleVersion.minorVersion() == storeVersionIdentifier.getMinorVersion()
                    && possibleVersion.formatName().equals(storeVersionIdentifier.getFormatName())) {
                foundVersion = possibleVersion;
                break;
            }
        }
        return Optional.ofNullable(foundVersion);
    }

    public BlockStoreVersion findStoreVersionOrThrow(StoreVersionIdentifier storeVersionIdentifier) {
        Optional<BlockStoreVersion> storeVersion = findStoreVersion(storeVersionIdentifier);

        return storeVersion.orElseThrow(() -> new IllegalArgumentException(
                "Unknown store version '" + storeVersionIdentifier.getStoreVersionUserString() + "'"));
    }

    public StoreVersionIdentifier findLatestVersion(String format) {
        BlockStoreVersion blockStoreVersion = Arrays.stream(knownFormats)
                .filter(formatVersion -> formatVersion.formatName().equals(format))
                .max(comparingInt(BlockStoreVersion::majorVersion).thenComparingInt(BlockStoreVersion::minorVersion))
                .orElseThrow(() -> new IllegalArgumentException("Unknown format family: '" + format + "'"));

        return new StoreVersionIdentifier(
                blockStoreVersion.storageEngineFactoryName(),
                blockStoreVersion.formatName(),
                blockStoreVersion.majorVersion(),
                blockStoreVersion.minorVersion());
    }

    public StoreVersionIdentifier findLatestMinor(BlockStoreVersion currentVersion) {
        BlockStoreVersion blockStoreVersion = Arrays.stream(knownFormats)
                .filter(format -> format.formatName().equals(currentVersion.formatName())
                        && format.majorVersion() == currentVersion.majorVersion())
                .max(comparingInt(BlockStoreVersion::minorVersion))
                .get();

        return new StoreVersionIdentifier(
                blockStoreVersion.storageEngineFactoryName(),
                blockStoreVersion.formatName(),
                blockStoreVersion.majorVersion(),
                blockStoreVersion.minorVersion());
    }

    protected static BlockStoreVersion[] knownFormats(BlockStoreVersions blockStoreVersions) {
        return blockStoreVersions.knownFormats;
    }
}
