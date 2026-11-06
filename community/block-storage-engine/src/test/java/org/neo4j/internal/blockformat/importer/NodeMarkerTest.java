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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.importer.EntitiesToImportLater.Codec.LARGE_ENTRY_HEADER_FLAG;
import static org.neo4j.internal.blockformat.importer.EntitiesToImportLater.Codec.NODE_MARKER_HEADER_FLAG;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.importer.RelationshipsToImportLater.NodeMarker;

class NodeMarkerTest {
    @Test
    void shouldRoundTrip() throws IOException {
        NodeMarker marker = new NodeMarker(7, 1234L, 9, 4242L);

        NodeMarker read = read(write(marker));

        assertThat(read).isEqualTo(marker);
    }

    // A header that carries none of the node-marker record-type bits is some other record, not a node marker.
    @Test
    void shouldRejectAllZeroHeader() throws IOException {
        byte[] bytes = bytesWithHeader((byte) 0);

        assertThat(read(bytes)).isNull();
    }

    // Only the record-type bits identify a node marker; the remaining header bits are unused and must be ignored when
    // decoding, so a node marker still decodes when they are set.
    @Test
    void shouldAcceptNodeMarkerHeaderWithLowerBitsSet() throws IOException {
        byte header = (byte) (NODE_MARKER_HEADER_FLAG | 0b00000001);

        NodeMarker read = read(bytesWithHeader(header));

        assertThat(read).isEqualTo(new NodeMarker(7, 1234L, 9, 4242L));
    }

    @Test
    void shouldRejectLargeEntryHeader() throws IOException {
        byte[] bytes = bytesWithHeader(LARGE_ENTRY_HEADER_FLAG);

        assertThat(read(bytes)).isNull();
    }

    private static byte[] write(NodeMarker marker) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        marker.write(new DataOutputStream(out));
        return out.toByteArray();
    }

    private static NodeMarker read(byte[] bytes) throws IOException {
        return NodeMarker.read(new DataInputStream(new ByteArrayInputStream(bytes)));
    }

    // The marker body of new NodeMarker(7, 1234, 9, 4242) prefixed with the given header byte.
    private static byte[] bytesWithHeader(byte header) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            DataOutputStream data = new DataOutputStream(out);
            data.writeByte(header);
            data.writeInt(7);
            data.writeLong(1234L);
            data.writeInt(9);
            data.writeLong(4242L);
            return out.toByteArray();
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
