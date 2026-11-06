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
package org.neo4j.internal.blockformat.dense;

import org.neo4j.index.internal.gbptree.KeyLayout;
import org.neo4j.io.pagecache.PageCursor;

public class NodeIdKeyLayout extends KeyLayout.Adapter<NodeIdKey> {
    public NodeIdKeyLayout() {
        super(true, 10293847, 1, 0);
    }

    @Override
    public NodeIdKey newKey() {
        return new NodeIdKey();
    }

    @Override
    public NodeIdKey copyKey(NodeIdKey key, NodeIdKey into) {
        into.nodeId = key.nodeId;
        return into;
    }

    @Override
    public int keySize(NodeIdKey key) {
        return Long.BYTES;
    }

    @Override
    public void writeKey(PageCursor cursor, NodeIdKey key) {
        cursor.putLong(key.nodeId);
    }

    @Override
    public void readKey(PageCursor cursor, NodeIdKey into, int keySize) {
        into.nodeId = cursor.getLong();
    }

    @Override
    public void initializeAsLowest(NodeIdKey key) {
        key.nodeId = Long.MIN_VALUE;
    }

    @Override
    public void initializeAsHighest(NodeIdKey key) {
        key.nodeId = Long.MAX_VALUE;
    }

    @Override
    public int compare(NodeIdKey o1, NodeIdKey o2) {
        return Long.compare(o1.nodeId, o2.nodeId);
    }
}
