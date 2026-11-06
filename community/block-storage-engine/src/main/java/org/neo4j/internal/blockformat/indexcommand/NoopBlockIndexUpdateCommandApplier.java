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
package org.neo4j.internal.blockformat.indexcommand;

import java.io.IOException;
import org.neo4j.internal.blockformat.BlockApplier;
import org.neo4j.storageengine.api.StorageCommand;

/**
 * This applier just filters out {@link IndexUpdateCommand}s.
 */
public class NoopBlockIndexUpdateCommandApplier implements BlockApplier {

    private final BlockApplier delegate;

    public NoopBlockIndexUpdateCommandApplier(BlockApplier delegate) {
        this.delegate = delegate;
    }

    @Override
    public void beginTx(long transactionId, long appendIndex, boolean isLast) {
        delegate.beginTx(transactionId, appendIndex, isLast);
    }

    @Override
    public void forDirectApplication(boolean counts, boolean degrees) {
        delegate.forDirectApplication(counts, degrees);
    }

    @Override
    public boolean visit(StorageCommand element) throws IOException {
        if (element instanceof IndexUpdateCommand<?>) {
            return false;
        }
        return delegate.visit(element);
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }
}
