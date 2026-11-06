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

import static org.neo4j.internal.blockformat.BlockFormatVersion.GLORIOUS_FUTURE;
import static org.neo4j.internal.blockformat.BlockFormatVersion.MASK;

import java.nio.file.Path;
import java.util.Set;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.configuration.Config;
import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseFile;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.logging.internal.LogService;
import org.neo4j.storageengine.api.StoreVersionCheck;
import org.neo4j.storageengine.api.StoreVersionIdentifier;

/**
 * Storage engine that can handle test formats for block format.
 * Recognizes 'block-test-format' as format for new dbs and existing
 * stores that has the custom location for metadatastore.
 */
@ServiceProvider
public class BlockStorageEngineFactoryForTest extends BlockStorageEngineFactory {
    static BlockStoreVersion FUTURE_MAJOR =
            new BlockStoreVersion(BlockLayoutVersionFuture.INSTANCE, BlockFormatVersion.V1.versionByte, false, "None");
    static BlockStoreVersion FUTURE_MAJOR_AND_MINOR =
            new BlockStoreVersion(BlockLayoutVersionFuture.INSTANCE, GLORIOUS_FUTURE.versionByte, false, "None");

    static String NAME = "block-test-engine";
    static String FORMAT = "block-test-format";

    static String METADATA_NAME = "block.specialMetadata.db";
    static BlockStoreVersion[] VERSIONS_WITH_FUTURE =
            ArrayUtil.concat(BlockStoreVersions.INSTANCE.knownFormats, FUTURE_MAJOR, FUTURE_MAJOR_AND_MINOR);

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public BlockStoreVersions supportedStoreVersions() {
        return new BlockStoreVersions(VERSIONS_WITH_FUTURE) {
            // The tests using this class uses the real block format but another name. But it needs to find block format
            // to migrate to, thus we override this here
            @Override
            public StoreVersionIdentifier findLatestVersion(String format) {
                return super.findLatestVersion(BlockStoreVersion.DEFAULT_NAME);
            }
        };
    }

    @Override
    public Set<String> supportedFormats(boolean includeDevelopmentFormats) {
        return Set.of(FORMAT);
    }

    @Override
    public boolean isDeprecated(String formatName) {
        if (!formatName.equals(BlockStoreVersion.DEFAULT_NAME) && !formatName.equals(FORMAT)) {
            throw new IllegalArgumentException("Format is not supported by engine");
        }
        return false;
    }

    @Override
    public BlockTestLayout databaseLayout(Neo4jLayout neo4jLayout, String databaseName) {
        return new BlockTestLayout(neo4jLayout, databaseName);
    }

    @Override
    public BlockTestLayout formatSpecificDatabaseLayout(DatabaseLayout plainLayout) {
        if (plainLayout instanceof BlockTestLayout blockLayout) {
            return blockLayout;
        } else {
            return databaseLayout(plainLayout.getNeo4jLayout(), plainLayout.getDatabaseName());
        }
    }

    @Override
    public StoreVersionCheck versionCheck(
            FileSystemAbstraction fs,
            DatabaseLayout databaseLayout,
            Config config,
            PageCache pageCache,
            LogService logService,
            CursorContextFactory contextFactory) {
        return new BlockTestLayoutCheck(
                fs, pageCache, formatSpecificDatabaseLayout(databaseLayout), config, contextFactory, this);
    }

    static class BlockTestLayoutCheck extends LayoutVersionCheck {

        BlockTestLayoutCheck(
                FileSystemAbstraction fs,
                PageCache pageCache,
                BlockTestLayout databaseLayout,
                Config config,
                CursorContextFactory contextFactory,
                BlockStorageEngineFactory factory) {
            super(fs, pageCache, databaseLayout, config, factory.supportedStoreVersions(), contextFactory);
        }

        @Override
        public MigrationCheckResult getAndCheckMigrationTargetVersion(
                String formatToMigrateTo, CursorContext cursorContext) {
            // Our versions say they are block versions - intercept here and use the real name instead of the test name
            return super.getAndCheckMigrationTargetVersion(BlockStoreVersion.DEFAULT_NAME, cursorContext);
        }

        @Override
        public StoreVersionIdentifier findLatestVersion(String format) {
            // Our versions say they are block versions - intercept here and use the real name instead of the test name
            return super.findLatestVersion(BlockStoreVersion.DEFAULT_NAME);
        }
    }

    /**
     * Test layout that overrides enough to work with a different metadata path.
     * Doesn't work correctly with all things.
     */
    public static class BlockTestLayout extends BlockDatabaseLayout {
        public BlockTestLayout(Neo4jLayout neo4jLayout, String databaseName) {
            super(neo4jLayout, databaseName);
        }

        @Override
        public StoreFile metadataStore() {
            return file(METADATA_NAME);
        }

        @Override
        public Path pathForExistsMarker() {
            return path(METADATA_NAME);
        }

        @Override
        protected StoreFile toPath(DatabaseFile databaseFile) {
            if (isMetaDataStoreFile(databaseFile)) {
                return metadataStore();
            }
            return super.toPath(databaseFile);
        }

        @Override
        protected String fileName(BlockDatabaseFile databaseFile) {
            if (isMetaDataStoreFile(databaseFile)) {
                return metadataStore().storeBaseFileName().toString();
            }
            return super.fileName(databaseFile);
        }

        @Override
        public StoreFile file(DatabaseFile databaseFile) {
            if (isMetaDataStoreFile(databaseFile)) {
                return metadataStore();
            }
            return super.file(databaseFile);
        }

        private static boolean isMetaDataStoreFile(DatabaseFile databaseFile) {
            return databaseFile == BlockDatabaseFile.METADATA_STORE || databaseFile == BlockDatabaseFile.EXISTS_MARKER;
        }
    }

    public static class BlockLayoutVersionFuture extends BlockLayoutVersion_V1 {
        static BlockLayoutVersionFuture INSTANCE = new BlockLayoutVersionFuture();

        public BlockLayoutVersionFuture() {
            super();
        }

        @Override
        public int majorVersion() {
            if (super.majorVersion() < 0) {
                return Byte.MIN_VALUE;
            }
            return Byte.MAX_VALUE;
        }

        @Override
        public BlockFormatVersion versionOrUnknown(byte versionByte) {
            versionByte = (byte) (versionByte & MASK);
            if (versionByte == GLORIOUS_FUTURE.versionByte) {
                return GLORIOUS_FUTURE;
            }
            return super.versionOrUnknown(versionByte);
        }

        @Override
        public BlockFormatVersion latestSupportedVersion(KernelVersion kernelVersion) {
            if (kernelVersion == KernelVersion.GLORIOUS_FUTURE) {
                return GLORIOUS_FUTURE;
            }
            return super.latestSupportedVersion(kernelVersion);
        }

        @Override
        public boolean validVersion(BlockFormatVersion version) {
            return version == GLORIOUS_FUTURE || super.validVersion(version);
        }
    }
}
