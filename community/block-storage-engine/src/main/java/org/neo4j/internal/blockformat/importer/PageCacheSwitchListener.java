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
package org.neo4j.internal.blockformat.importer;

import java.io.IOException;
import org.neo4j.io.pagecache.PageCache;

/**
 * {@link BlockBatchImporterLogic} may decide to switch the page cache to a different size between node
 * and relationship import, for performance reasons and for better co-operation with {@link org.neo4j.internal.batchimport.cache.idmapping.IdMapper}.
 * In some scenarios there may be other components involved that depends on the page cache, and so this is
 * a way for such components to get notified about a page cache switch and act accordingly.
 */
interface PageCacheSwitchListener {
    void beforeFlushPageCache() throws IOException;

    void beforeClosePageCache() throws IOException;

    void afterSwitchPageCache(PageCache pageCache) throws IOException;
}
