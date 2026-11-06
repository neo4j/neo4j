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
import org.neo4j.internal.blockformat.BlockCommand;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.storageengine.api.UpdateMode;
import org.neo4j.string.Mask;

public abstract sealed class IndexUpdateCommand<T> extends BlockCommand
        permits TokenIndexUpdateCommand, ValueIndexUpdateCommand {
    protected final UpdateMode updateMode;
    protected final long indexId;
    protected final long entityId;

    public IndexUpdateCommand(
            BlockCommandSerialization serialization, UpdateMode updateMode, long indexId, long entityId) {
        super(serialization);
        this.updateMode = updateMode;
        this.indexId = indexId;
        this.entityId = entityId;
    }

    public UpdateMode getUpdateMode() {
        return updateMode;
    }

    public long getIndexId() {
        return indexId;
    }

    public long getEntityId() {
        return entityId;
    }

    public abstract T getBefore();

    public abstract T getAfter();

    @Override
    public abstract String toString(Mask mask);

    @Override
    public void serialize(WritableChannel channel) throws IOException {
        serialization.writeIndexUpdateCommand(channel, this);
    }
}
