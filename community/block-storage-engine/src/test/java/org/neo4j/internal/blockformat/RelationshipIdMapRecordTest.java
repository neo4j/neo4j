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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.neo4j.io.pagecache.StubPageCursor;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class RelationshipIdMapRecordTest {
    @Inject
    private RandomSupport rnd;

    private final StubPageCursor pageCursor = new StubPageCursor(0, MuninnPageCache.PAGE_SIZE);

    @Test
    void writeAndRead() throws IOException {
        final long SOURCE = 1;
        final long TARGET = 7;
        final int TYPE = 9;
        final long ID = 0L;
        var writeRecord = new RelationshipIdMapRecord();
        writeRecord.init(ID, true, SOURCE, TARGET, TYPE);

        pageCursor.next(0);
        pageCursor.mark();
        writeRecord.write(pageCursor);

        var readRecord = new RelationshipIdMapRecord();
        pageCursor.setOffsetToMark();
        readRecord.read(pageCursor, ID);

        assertThat(writeRecord).isEqualTo(readRecord);
    }

    @Test
    void writeAndReadNotInUse() throws IOException {
        final long ID = 0L;
        var writeRecord = new RelationshipIdMapRecord();
        writeRecord.init(ID, false, 0, 0, 0);

        pageCursor.next(0);
        pageCursor.mark();
        writeRecord.write(pageCursor);

        var readRecord = new RelationshipIdMapRecord();
        pageCursor.setOffsetToMark();
        readRecord.read(pageCursor, ID);

        assertThat(readRecord.inUse()).isFalse();
    }

    @Test
    void writeAndReadRandom() throws IOException {
        final var ID = 0L;
        final var writeRecord = new RelationshipIdMapRecord();
        for (int i = 0; i < 100; i++) {
            var source = rnd.nextLong(1L << 48);
            var target = rnd.nextLong(1L << 48);
            var type = rnd.nextInt(1 << 30);
            var inUse = rnd.nextBoolean();
            writeRecord.init(0, inUse, source, target, type);
            pageCursor.next(0);
            pageCursor.mark();
            writeRecord.write(pageCursor);

            var readRecord = new RelationshipIdMapRecord();
            pageCursor.setOffsetToMark();
            readRecord.read(pageCursor, ID);

            assertThat(writeRecord).isEqualTo(readRecord);
        }
    }
}
