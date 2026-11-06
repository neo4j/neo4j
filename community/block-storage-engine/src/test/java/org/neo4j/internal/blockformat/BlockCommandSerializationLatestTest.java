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

import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.configuration.Config;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;

@EphemeralPageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
public class BlockCommandSerializationLatestTest extends BlockCommandSerializationTestBase {
    private final BlockCommandSerialization SERIALIZATION =
            BlockCommandReaderFactory.INSTANCE.get(KernelVersion.getLatestVersion(Config.defaults()));
    private final BlockLayoutVersion LAYOUT_VERSION = StoreTestUtilities.LATEST_LAYOUT_VERSION;
    private final BlockFormatVersion VERSION = LAYOUT_VERSION.latestSupportedVersion(SERIALIZATION.kernelVersion());

    protected BlockFormatVersion getBlockFormatVersion() {
        return VERSION;
    }

    protected BlockCommandSerialization getBlockCommandSerialization() {
        return SERIALIZATION;
    }

    @Override
    protected boolean commandsEqual(BlockCommand expected, BlockCommand actual) {
        return actual.equalsDisregatingFutureParts(expected);
    }
}
