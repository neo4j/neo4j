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
package org.neo4j.kernel.api.impl.index.storage;

import java.io.IOException;
import java.nio.file.Path;
import org.neo4j.configuration.Config;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.api.impl.index.lucene.LuceneContext;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDirectory;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDirectoryFactory;
import org.neo4j.kernel.api.impl.index.lucene.LuceneSettings;
import org.neo4j.kernel.api.impl.index.lucene.VmMapCountGuard;
import org.neo4j.kernel.api.impl.index.lucene.v10.Lucene10DirectoryFactory;
import org.neo4j.logging.InternalLogProvider;

public interface DirectoryFactory extends AutoCloseable {
    LuceneDirectoryFactory CURRENT = Lucene10DirectoryFactory.INSTANCE;

    LuceneDirectory open(Path dir) throws IOException;

    LuceneContext getContext();

    static DirectoryFactory directoryFactory(
            LuceneContext luceneContext, FileSystemAbstraction fs, Config config, InternalLogProvider logProvider) {
        return fs.isPersistent() ? persistent(luceneContext, config, logProvider) : inMemory(luceneContext, fs);
    }

    static DirectoryFactory persistent(LuceneContext luceneContext, Config config, InternalLogProvider logProvider) {
        return new PersistentDirectoryFactory(
                luceneContext, new VmMapCountGuard(config.get(LuceneSettings.lucene_map_count_threshold), logProvider));
    }

    static DirectoryFactory inMemory(LuceneContext luceneContext) {
        return luceneContext.directoryFactory().newInMemoryDirectoryFactory();
    }

    static DirectoryFactory inMemory(LuceneContext luceneContext, FileSystemAbstraction fs) {
        return luceneContext.directoryFactory().newInMemoryDirectoryFactory(fs);
    }

    class PersistentDirectoryFactory implements DirectoryFactory {
        private final LuceneContext luceneContext;
        private final VmMapCountGuard mapCountGuard;

        private PersistentDirectoryFactory(LuceneContext luceneContext, VmMapCountGuard mapCountGuard) {
            this.luceneContext = luceneContext;
            this.mapCountGuard = mapCountGuard;
        }

        @Override
        public LuceneDirectory open(Path dir) throws IOException {
            return luceneContext.directoryFactory().openPersistent(dir, mapCountGuard);
        }

        @Override
        public LuceneContext getContext() {
            return luceneContext;
        }

        @Override
        public void close() {}
    }
}
