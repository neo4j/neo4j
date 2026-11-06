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

import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.Type;

class RelationshipIdColumnsTest {
    private static final Extractors EXTRACTORS = new Extractors();
    private static final Group START_GROUP = new Group(0, "start");
    private static final Group END_GROUP = new Group(1, "end");

    @Test
    void shouldExtractEndpointsIndependently() {
        Entry[] entries = {
            idEntry("a", Type.START_ID, START_GROUP),
            idEntry("b", Type.START_ID, START_GROUP),
            typeEntry(),
            idEntry("c", Type.END_ID, END_GROUP)
        };

        RelationshipIdColumns idColumns = RelationshipIdColumns.of(entries);

        assertThat(idColumns.start().allIndexes().toArray()).containsExactly(0, 1);
        assertThat(idColumns.start().group()).isEqualTo(START_GROUP);
        assertThat(idColumns.end().allIndexes().toArray()).containsExactly(3);
        assertThat(idColumns.end().group()).isEqualTo(END_GROUP);
    }

    @Test
    void shouldSortUnionOfEndpointIndexes() {
        Entry[] entries = {
            idEntry("c", Type.END_ID, END_GROUP),
            idEntry("a", Type.START_ID, START_GROUP),
            typeEntry(),
            idEntry("b", Type.START_ID, START_GROUP)
        };

        RelationshipIdColumns idColumns = RelationshipIdColumns.of(entries);

        assertThat(idColumns.allIndexes().toArray()).containsExactly(0, 1, 3);
    }

    @Test
    void shouldReportRelationshipEntityType() {
        Entry[] entries = {idEntry("a", Type.START_ID, START_GROUP), typeEntry(), idEntry("b", Type.END_ID, END_GROUP)};

        assertThat(RelationshipIdColumns.of(entries).entityType()).isEqualTo(EntityType.RELATIONSHIP);
        assertThat(NodeIdColumns.of(entries).entityType()).isEqualTo(EntityType.NODE);
    }

    @Test
    void shouldYieldEmptyEndpointsWhenAbsent() {
        // Upstream header validation rejects headers without endpoints, so this only documents the fallback.
        Entry[] entries = {typeEntry(), propertyEntry("p")};

        RelationshipIdColumns idColumns = RelationshipIdColumns.of(entries);

        assertThat(idColumns.start().allIndexes().toArray()).isEmpty();
        assertThat(idColumns.start().group()).isNull();
        assertThat(idColumns.end().allIndexes().toArray()).isEmpty();
        assertThat(idColumns.end().group()).isNull();
        assertThat(idColumns.allIndexes().toArray()).isEmpty();
    }

    private static Entry idEntry(String name, Type type, Group group) {
        return new Entry(name, type, group, EXTRACTORS.string());
    }

    private static Entry typeEntry() {
        return new Entry(null, Type.TYPE, new Group(0, null), EXTRACTORS.string());
    }

    private static Entry propertyEntry(String name) {
        return new Entry(name, Type.PROPERTY, new Group(0, null), EXTRACTORS.string());
    }
}
