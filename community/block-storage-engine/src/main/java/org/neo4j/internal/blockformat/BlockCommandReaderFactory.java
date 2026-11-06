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
package org.neo4j.internal.blockformat;

import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.CommandReaderFactory;

/**
 * The {@link CommandReaderFactory} for block format, able to hand out {@link org.neo4j.storageengine.api.CommandReader}
 * for any {@link KernelVersion}.
 * <p>
 * It's also internally used to get command serializers and command building logic (a.k.a. write path logic)
 * per kernel version.
 */
public final class BlockCommandReaderFactory implements CommandReaderFactory {
    public static final BlockCommandReaderFactory INSTANCE = new BlockCommandReaderFactory();

    private BlockCommandReaderFactory() {}

    @Override
    public BlockCommandSerialization get(KernelVersion version) {
        return switch (version) {
            case V4_0 ->
                throw new IllegalStateException("Serialization is not supported for legacy format version " + version);
            case V4_2, V4_3_D4, V4_4, V5_0, V5_7, V5_8, V5_9, V5_10, V5_11, V5_12, V5_13 ->
                throw new IllegalStateException("Serialization is not supported for format version " + version);
            case V5_14 -> BlockCommandSerializationV5_14.INSTANCE;
            case V5_15 -> BlockCommandSerializationV5_14.V5_15_INSTANCE;
            case V5_18 -> BlockCommandSerializationV5_14.V5_18_INSTANCE;
            case V5_19 -> BlockCommandSerializationV5_14.V5_19_INSTANCE;
            case V5_20 -> BlockCommandSerializationV5_14.V5_20_INSTANCE;
            case V5_22 -> BlockCommandSerializationV5_14.V5_22_INSTANCE;
            case V5_23 -> BlockCommandSerializationV5_14.V5_23_INSTANCE;
            case V5_25 -> BlockCommandSerializationV5_14.V5_25_INSTANCE;
            case V2025_04 -> BlockCommandSerializationV5_14.V2025_04_INSTANCE;
            case V2025_05 -> BlockCommandSerializationV2025_05.INSTANCE;
            case V2025_07 -> BlockCommandSerializationV2025_07.INSTANCE;
            case V2025_08 -> BlockCommandSerializationV2025_07.V2025_08_INSTANCE;
            case V2025_09 -> BlockCommandSerializationV2025_07.V2025_09_INSTANCE;
            case V2025_10 -> BlockCommandSerializationV2025_10.INSTANCE;
            case V2025_11 -> BlockCommandSerializationV2025_11.INSTANCE;
            case V2026_01 -> BlockCommandSerializationV2026_01.V2026_01_INSTANCE;
            case V2026_02 -> BlockCommandSerializationV2026_01.V2026_02_INSTANCE;
            case V2026_06 -> BlockCommandSerializationV2026_06.V2026_06_INSTANCE;
            case V2026_07 -> BlockCommandSerializationV2026_06.V2026_07_INSTANCE;
            case V2026_08 -> BlockCommandSerializationV2026_08.V2026_08_INSTANCE;
            case V2026_10 -> BlockCommandSerializationV2026_08.V2026_10_INSTANCE;
            case V2026_11 -> BlockCommandSerializationV2026_11.V2026_11_INSTANCE;
            case GLORIOUS_FUTURE -> BlockCommandSerializationGloriousFuture.INSTANCE;
        };
    }
}
