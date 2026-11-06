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
import static org.neo4j.internal.blockformat.BlockAnalysis.PartType.PROPERTIES;
import static org.neo4j.internal.blockformat.BlockAnalysis.PartType.RELATIONSHIPS;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.DENSE;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.X1;
import static org.neo4j.internal.blockformat.BlockAnalysis.layout;
import static org.neo4j.values.storable.Values.stringValue;

import org.junit.jupiter.api.Test;

class BlockAnalysisTest extends CursorsTest {

    @Test
    void shouldTreatUnstoredNodeAsEmptyPhysicalLayout() {
        var node = node();

        assertThat(analysis.matchesPhysicalLayout(node.id(), layout().add(RELATIONSHIPS, DENSE)))
                .isFalse();
    }

    @Test
    void shouldTreatNotInUseRecordOnExistingPageAsEmptyPhysicalLayout() {
        var storedNode = node().property(0, stringValue("value"));
        store();
        var unstoredNode = node();

        assertThat(analysis.matchesPhysicalLayout(storedNode.id(), layout().add(PROPERTIES, X1)))
                .isTrue();
        assertThat(analysis.matchesPhysicalLayout(unstoredNode.id(), layout().add(RELATIONSHIPS, DENSE)))
                .isFalse();
    }
}
