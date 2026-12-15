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
package org.neo4j.kernel.impl.api.security.visibility;

import java.util.function.BiConsumer;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.neo4j.internal.kernel.api.security.SelectedPropertiesProvider;
import org.neo4j.kernel.api.security.visibility.Entity;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * The general contract's view of one entity. Every property is read from the store, plus the transaction's own
 * changes, the first time the filter asks for one, and at most once per check.
 */
final class EntityView implements Entity {
    private final boolean node;
    private final int[] labelsOrType;
    private final SelectedPropertiesProvider provider;
    private final TokenHolders tokens;
    private IntObjectMap<Value> properties;

    EntityView(boolean node, int[] labelsOrType, SelectedPropertiesProvider provider, TokenHolders tokens) {
        this.node = node;
        this.labelsOrType = labelsOrType;
        this.provider = provider;
        this.tokens = tokens;
    }

    private IntObjectMap<Value> properties() {
        if (properties == null) {
            properties = provider.get(PropertySelection.ALL_PROPERTIES);
        }
        return properties;
    }

    @Override
    public boolean isNode() {
        return node;
    }

    @Override
    public int[] labelsOrType() {
        return labelsOrType.clone();
    }

    @Override
    public Value property(String key) {
        int keyId = tokens.propertyKeyTokens().getIdByName(key);
        if (keyId == TokenConstants.NO_TOKEN) {
            return Values.NO_VALUE;
        }
        Value value = properties().get(keyId);
        return value == null ? Values.NO_VALUE : value;
    }

    @Override
    public void forEachProperty(BiConsumer<String, Value> action) {
        properties().forEachKeyValue((key, value) -> {
            if (value != null && value != Values.NO_VALUE) {
                action.accept(tokens.propertyKeyGetName(key), value);
            }
        });
    }
}
