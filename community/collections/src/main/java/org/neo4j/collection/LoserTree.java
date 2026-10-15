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
package org.neo4j.collection;

import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Iterator;
import org.neo4j.function.ThrowingSupplier;

/**
 * A tournament (loser) tree used for merging multiple sorted streams into one stream. Each selection of the next entry
 * costs {@code ceil(log2(sources))} key comparisons regardless of how many sources there are.
 * Ties are broken towards the source that was added first.
 */
public class LoserTree<T, E extends Exception> implements ThrowingSupplier<T, E> {
    private final ThrowingSupplier<T, E>[] sources;

    // Tournament tree state. Leaf i is source i. Internal node t (1 <= t < k) holds the index of the
    // source that lost the match played at that node, tree[0] holds the overall winner. A source index of k is the
    // initial sentinel, which compares lower than everything so that the tree can be built by simply playing every
    // leaf up towards the root.
    private final T[] heads; // current head key of each source, or null if that source is exhausted
    private final int[] tree;
    private final int k;
    private final Comparator<T> comparator;

    private boolean first = true;
    private int winner;

    @SuppressWarnings("unchecked")
    public LoserTree(Comparator<T> comparator, ThrowingSupplier<T, E>[] sources) throws E {
        this.sources = sources;
        this.heads = (T[]) new Object[sources.length];
        this.tree = new int[sources.length];
        this.k = sources.length;
        this.comparator = comparator;
        initialize();
    }

    @SuppressWarnings("unchecked")
    public LoserTree(Comparator<T> comparator, Collection<ThrowingSupplier<T, E>> sources) throws E {
        this(comparator, (ThrowingSupplier<T, E>[]) sources.toArray(new ThrowingSupplier[0]));
    }

    public static <T> Collection<ThrowingSupplier<T, RuntimeException>> asSources(Collection<Iterator<T>> iterators) {
        return iterators.stream().map(LoserTree::asSource).toList();
    }

    private static <T> ThrowingSupplier<T, RuntimeException> asSource(Iterator<T> iterator) {
        return () -> iterator.hasNext() ? iterator.next() : null;
    }

    /**
     * @return The next value from the winner source, or {@code null} if all sources are exhausted.
     * @throws E If an exception occurs while retrieving the next value from a source.
     */
    @Override
    public T get() throws E {
        if (first) {
            first = false;
        } else {
            if (heads[winner] == null) {
                // All sources exhausted, this was already reported on the previous call
                return null;
            }
            advance(winner);
            replay(winner);
        }
        winner = tree[0];
        return heads[winner] != null ? heads[winner] : null;
    }

    /**
     * Index (matching offset in the array of sources) of the winner from the most recent successful call
     * to {@link #get()}.
     */
    public int winnerIndex() {
        return winner;
    }

    private void initialize() throws E {
        for (int i = 0; i < k; i++) {
            advance(i);
        }
        Arrays.fill(tree, k);
        for (int i = k - 1; i >= 0; i--) {
            replay(i);
        }
    }

    private void advance(int source) throws E {
        heads[source] = sources[source].get();
    }

    /**
     * Plays source {@code s} up the tree from its leaf: at every internal node the loser stays and the winner continues upwards,
     * ending with the overall winner at the root.
     */
    private void replay(int s) {
        for (int t = (s + k) >>> 1; t > 0; t >>>= 1) {
            int other = tree[t];
            if (wins(other, s)) {
                tree[t] = s;
                s = other;
            }
        }
        tree[0] = s;
    }

    /**
     * @return whether source {@code a} is selected before source {@code b}. The sentinel (index k) beats everything so that it gets
     * pushed up and out of the tree during initialization, an exhausted source (null head) loses against everything.
     */
    private boolean wins(int a, int b) {
        if (a == k) {
            return true;
        }
        if (b == k) {
            return false;
        }
        T headA = heads[a];
        T headB = heads[b];
        if (headA == null) {
            return false;
        }
        if (headB == null) {
            return true;
        }
        int comparison = comparator.compare(headA, headB);
        return comparison < 0 || (comparison == 0 && a < b);
    }
}
