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
package org.neo4j.batchimport.api;

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;

import java.io.Closeable;
import java.io.IOException;

/**
 * Used by the {@link BatchImporter} to write index entries as it imports node & relationship entities.
 */
public interface IndexImporter extends Closeable {
    IndexImporter EMPTY_IMPORTER = new EmptyIndexImporter();

    /**
     * @param parallel if {@code true} uses a parallel internal writer, which also means that there
     * can be multiple concurrent writers writing index entries.
     * @return a new {@link Writer} able to write index entries.
     */
    Writer writer(boolean parallel);

    /**
     * Makes what every closed writer wrote durable, as one consistent state. Called only while no writer is open.
     *
     * @throws UnsupportedOperationException for an importer whose index cannot be checkpointed while it is open.
     */
    default void checkpoint() throws IOException {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " cannot be checkpointed");
    }

    class EmptyIndexImporter implements IndexImporter, Writer {
        @Override
        public void checkpoint() {}

        @Override
        public void change(long entity, int[] removals, int[] additions) {}

        @Override
        public void close() throws IOException {}

        @Override
        public Writer writer(boolean parallel) {
            return this;
        }

        @Override
        public void yield() {}
    }

    interface Writer extends Closeable {
        /**
         * Called by the batch importer for entity that is imported
         * @param entity the id of the entity (node id/relationship id)
         * @param tokens the tokens associated with the entity (labels/relationship types)
         */
        default void add(long entity, int[] tokens) {
            change(entity, EMPTY_INT_ARRAY, tokens);
        }

        /**
         * Called by the batch importer for entity that is removed, typically after observing
         * duplicate entities or entities violating constraints.
         * @param entity the id of the entity (node id/relationship id)
         * @param tokens the tokens associated with the entity (labels/relationship types)
         */
        default void remove(long entity, int[] tokens) {
            change(entity, tokens, EMPTY_INT_ARRAY);
        }

        /**
         * Called by the batch importer for entity that has changes in its entity tokens
         *
         * @param entity    the id of the entity (node id/relationship id)
         * @param removals  labels to remove,
         * @param additions labels to add,
         */
        void change(long entity, int[] removals, int[] additions);

        void yield();
    }

    interface Reader extends Closeable {}
}
