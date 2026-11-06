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

public class BlockCommandSerializationV2026_08 extends BlockCommandSerializationV2026_06 {
    static final BlockCommandSerializationV2026_08 V2026_08_INSTANCE =
            new BlockCommandSerializationV2026_08(KernelVersion.V2026_08);
    static final BlockCommandSerializationV2026_08 V2026_10_INSTANCE =
            new BlockCommandSerializationV2026_08(KernelVersion.V2026_10);

    protected BlockCommandSerializationV2026_08(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    private final GraphUpdates.VersionCustomizations versionCustomizations = new GraphUpdates.VersionCustomizations() {
        @Override
        public boolean supportsRelationshipPropertiesDataOffload() {
            return true;
        }

        @Override
        public boolean supportsIdenticalPropertyValueTracking() {
            return true;
        }

        @Override
        public boolean supportsUUIDValueType() {
            return true;
        }

        @Override
        public boolean supportsVectorArrayValueType() {
            return false;
        }

        @Override
        public boolean supportsFloat16VectorValueType() {
            return false;
        }
    };

    @Override
    public GraphUpdates.VersionCustomizations versionCustomizations() {
        return versionCustomizations;
    }
}
