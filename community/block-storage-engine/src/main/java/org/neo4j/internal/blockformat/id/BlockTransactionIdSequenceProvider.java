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
package org.neo4j.internal.blockformat.id;

import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.id.IdGeneratorSupplier;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.pagecache.context.CursorContext;

public class BlockTransactionIdSequenceProvider implements IdSequenceProvider<BlockStoreIdType> {
    private final IdGeneratorSupplier idGeneratorSupplier;

    public BlockTransactionIdSequenceProvider(IdGeneratorSupplier idGeneratorSupplier) {
        this.idGeneratorSupplier = idGeneratorSupplier;
    }

    @Override
    public IdSequence getIdSequence(BlockStoreIdType idType) {
        return idGeneratorSupplier.get(idType);
    }

    @Override
    public void release(CursorContext cursorContext) {}

    @Override
    public boolean reset() {
        return false;
    }
}
