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
package org.neo4j.kernel.api.index;

import java.io.IOException;
import java.util.Map;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;

/**
 * For an importer that populates value indexes itself, adding each entity as it writes it, rather than having
 * the indexing service scan the finished store.
 */
public interface ImporterIndexProviders {
    /**
     * @return the index providers over the context's database, usable until the returned handle is closed.
     */
    Providers open(KernelSchemaLifecycleContext context) throws IOException;

    /**
     * Writes samples for indexes populated outside the indexing service, and checkpoints them. Opens the index
     * statistics store for the duration of the call, so nothing else may have it open, a lifecycle manager
     * included.
     *
     * @param samples by index id.
     */
    void writeSamples(KernelSchemaLifecycleContext context, Map<Long, IndexSample> samples) throws IOException;

    interface Providers extends AutoCloseable {
        IndexProviderMap providers();

        @Override
        void close();
    }
}
