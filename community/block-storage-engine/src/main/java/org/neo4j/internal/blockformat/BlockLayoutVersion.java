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

/**
 * The idea here is to let the version contain some reference to static readers we can use
 * <p>
 * The layout version knows which {@link BlockFormatVersion}s it support and their corresponding readers
 */
public interface BlockLayoutVersion {
    int majorVersion();

    /**
     * This is useful when reading directly from the pagecache (inside a shouldRetry loop) where read might be garbage.
     *
     * @param versionByte the version byte
     * @return The corresponding version, or UNKNOWN if none match
     */
    BlockFormatVersion versionOrUnknown(byte versionByte);

    BlockFormatVersion latestSupportedVersion(KernelVersion kernelVersion);

    BlockFormatVersion version(byte versionByte);

    boolean validVersion(BlockFormatVersion version);

    void assertValidVersion(BlockFormatVersion version);

    LayoutBasedCursorSelector cursorSelector();

    class UnknownVersion implements BlockLayoutVersion {

        private final int majorVersion;

        public UnknownVersion(int majorVersion) {
            this.majorVersion = majorVersion;
        }

        @Override
        public int majorVersion() {
            return majorVersion;
        }

        @Override
        public BlockFormatVersion versionOrUnknown(byte versionByte) {
            return BlockFormatVersion.UNKNOWN;
        }

        @Override
        public BlockFormatVersion latestSupportedVersion(KernelVersion kernelVersion) {
            return BlockFormatVersion.UNKNOWN;
        }

        @Override
        public BlockFormatVersion version(byte versionByte) {
            BlockFormatVersion version = BlockFormatVersion.UNKNOWN;
            assertValidVersion(version);
            return version;
        }

        @Override
        public boolean validVersion(BlockFormatVersion version) {
            return false;
        }

        @Override
        public void assertValidVersion(BlockFormatVersion version) {
            assert false;
        }

        @Override
        public LayoutBasedCursorSelector cursorSelector() {
            return null;
        }
    }
}
