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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.EagerValueIndexEntryUpdate;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;
import org.neo4j.storageengine.api.UpdateMode;
import org.neo4j.values.storable.Value;

public class BlockIndexUpdatesState implements IndexUpdatesState {
    private final Consumer<StorageCommand> commandConsumer;
    private final BlockCommandSerialization serialization;
    private final MemoryTracker memoryTracker;
    private final List<TokenIndexEntryUpdate> tokenIndexUpdates = new ArrayList<>();
    private final Map<IndexEntityPair, EagerValueIndexEntryUpdate> valueIndexUpdates = new HashMap<>();

    public BlockIndexUpdatesState(
            Consumer<StorageCommand> commandConsumer,
            BlockCommandSerialization serialization,
            MemoryTracker memoryTracker) {
        this.commandConsumer = commandConsumer;
        this.serialization = serialization;
        this.memoryTracker = memoryTracker;
    }

    @Override
    public void addTokenUpdate(TokenIndexEntryUpdate tokenIndexUpdate) {
        tokenIndexUpdates.add(tokenIndexUpdate);
    }

    @Override
    public void putValueUpdate(IndexEntityPair key, EagerValueIndexEntryUpdate update) {
        valueIndexUpdates.put(key, update);
    }

    @Override
    public EagerValueIndexEntryUpdate getValueUpdate(IndexEntityPair key) {
        return valueIndexUpdates.get(key);
    }

    @Override
    public void close() throws Exception {
        int valueIndexCommandsSize = valueIndexUpdates.size();
        int tokenIndexCommandsSize = tokenIndexUpdates.size();
        if (valueIndexCommandsSize + tokenIndexCommandsSize == 0) {
            return;
        }
        memoryTracker.allocateHeap(valueIndexCommandsSize * ValueIndexUpdateCommand.SHALLOW_SIZE);
        memoryTracker.allocateHeap(tokenIndexCommandsSize * TokenIndexUpdateCommand.SHALLOW_SIZE);
        extractValueCommands();
        extractTokenCommands();
    }

    private void extractTokenCommands() {
        for (var update : tokenIndexUpdates) {
            IndexDescriptor indexKey = update.indexKey();
            commandConsumer.accept(new TokenIndexUpdateCommand(
                    serialization,
                    indexKey.getId(),
                    update.getEntityId(),
                    update.removed(),
                    update.added(),
                    indexKey.schema().entityType()));
        }
    }

    private void extractValueCommands() {
        for (var update : valueIndexUpdates.values()) {
            commandConsumer.accept(new ValueIndexUpdateCommand(
                    serialization,
                    update.updateMode(),
                    update.indexKey().getId(),
                    update.getEntityId(),
                    getBefore(update),
                    update.values()));
        }
    }

    private static Value[] getBefore(EagerValueIndexEntryUpdate update) {
        if (update.updateMode() == UpdateMode.CHANGED) {
            return update.beforeValues();
        }
        return null;
    }
}
