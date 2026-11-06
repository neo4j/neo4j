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

import java.nio.file.OpenOption;
import java.util.List;
import java.util.Random;
import org.eclipse.collections.api.set.ImmutableSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.configuration.Config;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.PageCacheConfig;
import org.neo4j.test.utils.PageCacheSupport;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
abstract class BareBoneSingleFileStoreTestBase {
    protected static final String STORE_FILE_NAME = "store";

    @Inject
    protected FileSystemAbstraction fileSystem;

    @Inject
    protected TestDirectory directory;

    @Inject
    protected RandomSupport random;

    @Inject
    protected LifeSupport life;

    protected final Config config;

    protected final ImmutableSet<OpenOption> openOptions;

    protected PageCache pageCache;

    protected final BlockFormatVersion version;
    protected final BlockLayoutVersion layoutVersion;

    BareBoneSingleFileStoreTestBase(OpenOption... openOptions) {
        this(Config.defaults(), openOptions);
    }

    BareBoneSingleFileStoreTestBase(Config config, OpenOption... openOptions) {
        this.config = config;
        this.openOptions = Stores.openOptions(config, pageCache).newWithAll(List.of(openOptions));
        this.layoutVersion = StoreTestUtilities.LATEST_LAYOUT_VERSION;
        this.version = layoutVersion.latestSupportedVersion(KernelVersion.getLatestVersion(config));
        layoutVersion.assertValidVersion(version);
    }

    @BeforeEach
    protected void setup() {
        final var pageCacheConfig = PageCacheConfig.config().withReservedPageBytes(PageCache.RESERVED_BYTES);
        this.pageCache = new PageCacheSupport(pageCacheConfig).getPageCache(fileSystem);
        life.add(LifecycleAdapter.onShutdown(pageCache::close));
    }

    protected byte[] randomData() {
        return randomData(this.random.random());
    }

    protected byte[] randomData(Random random) {
        return randomData(random, random.nextInt(50_000) + 10);
    }

    protected byte[] randomData(Random random, int length) {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return bytes;
    }
}
