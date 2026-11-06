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

import java.io.IOException;
import org.neo4j.internal.helpers.collection.Visitor;
import org.neo4j.storageengine.api.StorageCommand;

public interface BlockApplier extends Visitor<StorageCommand, IOException>, AutoCloseable {

    void beginTx(long transactionId, long appendIndex, boolean isLast);

    /**
     * Declares this applier to be used for direct application of commands. Note that this call with acquire
     * read locks for the counts and degrees held until the applier is closed.
     */
    void forDirectApplication(boolean counts, boolean degrees);
}
