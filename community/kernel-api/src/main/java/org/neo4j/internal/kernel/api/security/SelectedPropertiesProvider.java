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
package org.neo4j.internal.kernel.api.security;

import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.values.storable.Value;

/**
 * Returns map of property keys to property values that includes properties from the selection if available.
 */
@FunctionalInterface
public interface SelectedPropertiesProvider {
    IntObjectMap<Value> get(PropertySelection selection);

    /**
     * The id of the entity whose properties this provider reads, when the entity has no changes in the current
     * transaction, so that state kept per committed entity id applies to it.
     *
     * @return the entity id, or {@code -1} if unknown or changed in this transaction.
     */
    default long committedEntityReference() {
        return -1;
    }
}
