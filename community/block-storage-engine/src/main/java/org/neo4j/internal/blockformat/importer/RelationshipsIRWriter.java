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

import java.io.IOException;
import java.nio.ByteBuffer;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.NodeIdRange.Range;
import org.neo4j.io.fs.StoreChannel;

public interface RelationshipsIRWriter extends AutoCloseable {
    /**
     * Relationships are divided into ranges based on node ID, and in this case the relationship comes from user input
     * which means that this relationship should be noticed the first time one of the nodes is within the imported range.
     * So pick the lowest one.
     * @param mode the type of update to the relationships
     * @param startNode the ID of the source node of the relationship
     * @param endNode the ID of the target node of the relationship
     * @param type the ID for the type of the relationship
     * @param relationshipId the ID for the relationship, or {@link BlockConstants#NULL} if not yet known
     * @param rawProperties the properties of the relationship
     * @return the index of the range this relationship was written to - see {@link NodeIdRange}
     * @throws IOException if unable to write the relationship
     */
    int writeInitial(
            ApplicationMode mode,
            long startNode,
            long endNode,
            int type,
            long relationshipId,
            Iterable<InputProperty> rawProperties)
            throws IOException;

    /**
     * Relationships are divided into ranges based on node ID, and in this case the relationship comes from a previous
     * range which means that this relationship has had one side imported already, and we'll need to import it for the
     * other side later, i.e. in a higher node ID range.
     * @param mode the type of update to the relationships
     * @param startNode the ID of the source node of the relationship
     * @param endNode the ID of the target node of the relationship
     * @param type the ID for the type of the relationship
     * @param relationshipId the ID for the relationship. This should NOT be {@link BlockConstants#NULL}
     * @param properties the properties of the relationship
     * @param propertiesOffloaded flag indicating whether the property data exists in an auxiliary store
     * @return the index of the range this relationship was written to - see {@link NodeIdRange}
     * @throws IOException if unable to write the relationship
     */
    int writeFinal(
            ApplicationMode mode,
            long startNode,
            long endNode,
            int type,
            long relationshipId,
            ByteBuffer properties,
            boolean propertiesOffloaded)
            throws IOException;

    @Override
    void close() throws IOException;

    interface RelationshipsIRWriterFactory {
        /**
         * @return a new {@link RelationshipsIRWriter} to write the relationships
         */
        RelationshipsIRWriter newWriter();
    }

    interface RelationshipsIRAndPropertiesWriterFactory extends RelationshipsIRWriterFactory {
        /**
         * @return the total number of ranges used for IR and properties writing
         */
        int numberOfRanges();

        /**
         * @param rangeIx the index of the range in {@link NodeIdRange}
         * @return the range
         */
        Range range(int rangeIx);

        /**
         * @param rangeIx the relationships in a {@link NodeIdRange.Range} whose properties should be written out
         * @return a channel for writing IR properties
         * @throws IOException if unable to open the channel
         */
        StoreChannel openPropertiesChannel(int rangeIx) throws IOException;
    }
}
