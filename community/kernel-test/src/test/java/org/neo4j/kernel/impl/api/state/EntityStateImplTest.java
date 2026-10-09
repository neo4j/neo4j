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
package org.neo4j.kernel.impl.api.state;

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Iterator;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.collection.factory.OnHeapCollectionsFactory;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.values.storable.Values;

@ExtendWith(RandomExtension.class)
class EntityStateImplTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldListAddedProperties() {
        // Given
        EntityStateImpl state = new EntityStateImpl(1, OnHeapCollectionsFactory.INSTANCE, EmptyMemoryTracker.INSTANCE);
        state.addProperty(1, Values.of("Hello"));
        state.addProperty(2, Values.of("Hello"));
        state.removePropertyFromTxState(1);

        // When
        Iterator<StorageProperty> added = state.addedProperties().iterator();

        // Then
        assertThat(Iterators.asList(added)).isEqualTo(asList(new PropertyKeyValue(2, Values.of("Hello"))));
    }

    @Test
    void shouldListAddedPropertiesEvenIfPropertiesHaveBeenReplaced() {
        // Given
        EntityStateImpl state = new EntityStateImpl(1, OnHeapCollectionsFactory.INSTANCE, EmptyMemoryTracker.INSTANCE);
        state.addProperty(1, Values.of("Hello"));
        state.addProperty(1, Values.of("WAT"));
        state.addProperty(2, Values.of("Hello"));

        // When
        Iterator<StorageProperty> added = state.addedProperties().iterator();

        // Then
        assertThat(Iterators.asList(added))
                .isEqualTo(
                        asList(new PropertyKeyValue(1, Values.of("WAT")), new PropertyKeyValue(2, Values.of("Hello"))));
    }

    @Test
    void shouldConvertAddRemoveToChange() {
        // Given
        EntityStateImpl state = new EntityStateImpl(1, OnHeapCollectionsFactory.INSTANCE, EmptyMemoryTracker.INSTANCE);

        // When
        state.removePropertyFromStore(4);
        state.addProperty(4, Values.of("another value"));

        // Then
        assertThat(Iterators.asList(state.addedProperties().iterator()))
                .isEqualTo(asList(new PropertyKeyValue(4, Values.of("another value"))));
        assertTrue(state.removedProperties().isEmpty());
    }

    @Test
    void shouldProvideChangedOrRemovedPropertyKeysSorted() {
        // given
        EntityStateImpl state = new EntityStateImpl(1, OnHeapCollectionsFactory.INSTANCE, EmptyMemoryTracker.INSTANCE);
        int numAdded = random.nextInt(1, 10);
        MutableIntSet expected = IntSets.mutable.empty();
        for (int i = 0; i < numAdded; i++) {
            int key = random.nextInt(20);
            if (expected.add(key)) {
                state.addProperty(key, Values.of("Hello"));
            }
        }
        int numRemoved = random.nextInt(1, 10);
        for (int i = 0; i < numRemoved; i++) {
            int key = random.nextInt(20);
            if (expected.add(key)) {
                state.removePropertyFromStore(key);
            }
        }

        // when
        int[] actual = state.changedOrRemovedPropertyKeysSorted();

        // then
        assertThat(actual).isEqualTo(expected.toSortedArray());
    }
}
