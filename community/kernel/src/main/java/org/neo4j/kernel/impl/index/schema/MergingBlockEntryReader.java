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
package org.neo4j.kernel.impl.index.schema;

import static org.neo4j.io.IOUtils.closeAll;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.neo4j.collection.LoserTree;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.util.Preconditions;

/**
 * Take multiple {@link BlockEntryCursor} that each by themselves provide block entries in sorted order and lazily merge join, providing a view over all
 * entries from given cursors in sorted order.
 * Merging is done with a tournament (loser) tree over the sources, so selecting the next entry costs {@code ceil(log2(sources))} key comparisons
 * regardless of how many sources there are. Ties are broken towards the source that was added first.
 * Instances handed out from {@link #key()} and {@link #value()} are reused, consumer is responsible for creating copy if there is a need to cache results.
 */
public class MergingBlockEntryReader<KEY, VALUE> implements BlockEntryMerger<KEY, VALUE> {
    private final Layout<KEY, VALUE> layout;
    private final List<BlockEntryCursor<KEY, VALUE>> sources = new ArrayList<>();

    private LoserTree<KEY, IOException> merger;
    private boolean initialized;
    private KEY winner;

    MergingBlockEntryReader(Layout<KEY, VALUE> layout) {
        this.layout = layout;
    }

    @Override
    public void addSource(BlockEntryCursor<KEY, VALUE> source) {
        Preconditions.checkState(!initialized, "Cannot add sources after merging has started");
        sources.add(source);
    }

    @Override
    public boolean next() throws IOException {
        if (!initialized) {
            initialize();
        }

        winner = merger.get();
        return winner != null;
    }

    @Override
    public KEY key() {
        return winner;
    }

    @Override
    public VALUE value() {
        return sources.get(merger.winnerIndex()).value();
    }

    @Override
    public void close() throws IOException {
        closeAll(sources);
    }

    private void initialize() throws IOException {
        Preconditions.checkState(!sources.isEmpty(), "Cannot merge without any sources");
        initialized = true;
        merger = new LoserTree<>(
                layout,
                sources.stream()
                        .map(s -> (ThrowingSupplier<KEY, IOException>) () -> s.next() ? s.key() : null)
                        .collect(Collectors.toList()));
    }
}
