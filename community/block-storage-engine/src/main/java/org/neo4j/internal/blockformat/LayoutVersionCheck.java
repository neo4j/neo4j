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

import static java.lang.String.format;
import static org.neo4j.index.internal.gbptree.MultiRootGBPTree.NO_MONITOR;
import static org.neo4j.internal.blockformat.BlockStoreVersion.DEFAULT_NAME;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;
import java.util.function.Function;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.metadata.GBPTreeMetaDataStore;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.storageengine.api.StoreVersionCheck;
import org.neo4j.storageengine.api.StoreVersionIdentifier;

public class LayoutVersionCheck implements StoreVersionCheck {
    private final FileSystemAbstraction fs;
    private final PageCache pageCache;
    private final DatabaseLayout databaseLayout;
    private final Config config;
    private final BlockStoreVersions supportedVersions;
    private final CursorContextFactory contextFactory;

    LayoutVersionCheck(
            FileSystemAbstraction fs,
            PageCache pageCache,
            BlockDatabaseLayout databaseLayout,
            Config config,
            BlockStoreVersions supportedVersions,
            CursorContextFactory contextFactory) {
        this.fs = fs;
        this.pageCache = pageCache;
        this.databaseLayout = databaseLayout;
        this.config = config;
        this.supportedVersions = supportedVersions;
        this.contextFactory = contextFactory;
    }

    @Override
    public boolean isCurrentStoreVersionFullySupported(CursorContext cursorContext) {
        StoreVersionIdentifier currentVersion;
        try {
            currentVersion = readVersion();
        } catch (RuntimeException e) {
            return false;
        }

        return isStoreVersionFullySupported(currentVersion, cursorContext);
    }

    @Override
    public boolean isStoreVersionFullySupported(StoreVersionIdentifier storeVersion, CursorContext cursorContext) {
        return supportedVersions
                .findStoreVersion(storeVersion)
                .map(version -> !version.onlyForMigration())
                .orElse(false);
    }

    @Override
    public MigrationCheckResult getAndCheckMigrationTargetVersion(
            String formatToMigrateTo, CursorContext cursorContext) {
        return getAndCheckMigrationTargetVersionInternal(formatToMigrateTo, supportedVersions::findStoreVersion);
    }

    protected MigrationCheckResult getAndCheckMigrationTargetVersionInternal(
            String formatToMigrateTo, Function<StoreVersionIdentifier, Optional<BlockStoreVersion>> findStoreVersion) {
        StoreVersionIdentifier currentVersion;
        BlockStoreVersion storeVersion;
        try {
            currentVersion = readVersion();
            storeVersion = findStoreVersion
                    .apply(currentVersion)
                    .orElseThrow(() -> new IllegalArgumentException(
                            format("Unknown store version '%s'", currentVersion.getStoreVersionUserString())));
        } catch (Exception e) {
            return new MigrationCheckResult(MigrationOutcome.STORE_VERSION_RETRIEVAL_FAILURE, null, null, e);
        }

        if (formatToMigrateTo == null || DEFAULT_NAME.equals(formatToMigrateTo)) {
            StoreVersionIdentifier latestVersion = findLatestVersion(DEFAULT_NAME);

            if (storeVersion.majorVersion() == latestVersion.getMajorVersion()) {
                // All minor versions of a major version will either be supported or not since lazy migration should
                // work between them all.
                if (storeVersion.onlyForMigration()) {
                    return new MigrationCheckResult(
                            MigrationOutcome.UNSUPPORTED_TARGET_VERSION, currentVersion, latestVersion, null);
                }

                // Migrate even for a minor version change. Only changing the store id - lazy
                // migration will handle the rest.
                if (storeVersion.minorVersion() == latestVersion.getMinorVersion()) {
                    return new MigrationCheckResult(MigrationOutcome.NO_OP, currentVersion, latestVersion, null);
                }
            }
            return new MigrationCheckResult(MigrationOutcome.MIGRATION_POSSIBLE, currentVersion, latestVersion, null);
        }
        return new MigrationCheckResult(MigrationOutcome.UNSUPPORTED_MIGRATION_PATH, currentVersion, null, null);
    }

    @Override
    public StoreVersionIdentifier getCurrentVersion(CursorContext cursorContext)
            throws IllegalArgumentException, IllegalStateException {
        StoreVersionIdentifier currentVersion;
        currentVersion = readVersion();
        supportedVersions
                .findStoreVersion(currentVersion)
                .orElseThrow(() -> new IllegalArgumentException(
                        format("Unknown store version '%s'", currentVersion.getStoreVersionUserString())));
        return currentVersion;
    }

    @Override
    public UpgradeCheckResult getAndCheckUpgradeTargetVersion(CursorContext cursorContext) {
        StoreVersionIdentifier currentVersion;
        BlockStoreVersion storeVersion;
        try {
            currentVersion = readVersion();
            storeVersion = supportedVersions
                    .findStoreVersion(currentVersion)
                    .orElseThrow(() -> new IllegalArgumentException(
                            format("Unknown store version '%s'", currentVersion.getStoreVersionUserString())));
        } catch (Exception e) {
            return new UpgradeCheckResult(UpgradeOutcome.STORE_VERSION_RETRIEVAL_FAILURE, null, null, e);
        }

        // All minor versions of a major version will either be supported or not since lazy migration should work
        // between them all.
        if (storeVersion.onlyForMigration()) {
            return new UpgradeCheckResult(
                    UpgradeOutcome.UNSUPPORTED_TARGET_VERSION, currentVersion, currentVersion, null);
        }

        StoreVersionIdentifier latestMinor = supportedVersions.findLatestMinor(storeVersion);

        if (currentVersion.getMinorVersion() == latestMinor.getMinorVersion()) {
            return new UpgradeCheckResult(UpgradeOutcome.NO_OP, currentVersion, latestMinor, null);
        }

        // Upgrade the format version. No upgrade of any other stores, that is taken care of by
        // lazy migration on write path.
        return new UpgradeCheckResult(UpgradeOutcome.UPGRADE_POSSIBLE, currentVersion, latestMinor, null);
    }

    @Override
    public String getIntroductionVersionFromVersion(StoreVersionIdentifier versionIdentifier) {
        return supportedVersions
                .findStoreVersion(versionIdentifier)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Unknown store version '" + versionIdentifier.getStoreVersionUserString() + "'"))
                .introductionNeo4jVersion();
    }

    @Override
    public StoreVersionIdentifier findLatestVersion(String format) {
        return supportedVersions.findLatestVersion(format);
    }

    protected StoreVersionIdentifier readVersion() {
        try (var metadataProvider = new GBPTreeMetaDataStore(
                databaseLayout.getDatabaseName(),
                pageCache,
                fs,
                databaseLayout.metadataStore(),
                true,
                contextFactory,
                PageCacheTracer.NULL,
                Stores.openOptions(config, pageCache),
                true,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                () -> {
                    throw new IllegalStateException("Expected store to exist");
                },
                GBPTreeMetaDataStore.EMPTY_CREATION_HOOK,
                NO_MONITOR)) {
            return metadataProvider.getStoreId();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
