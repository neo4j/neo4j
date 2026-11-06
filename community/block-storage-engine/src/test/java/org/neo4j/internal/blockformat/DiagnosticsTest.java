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

import static org.neo4j.logging.LogAssertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.diagnostics.DiagnosticsLogger;
import org.neo4j.internal.diagnostics.DiagnosticsManager;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.InternalLog;

class DiagnosticsTest extends CursorsTest {

    private AssertableLogProvider assertableLogProvider;
    private DiagnosticsLogger diagnosticsLogger;
    private InternalLog errorLog;

    @BeforeEach
    void setUp() {
        assertableLogProvider = new AssertableLogProvider();
        InternalLog diagnosticsLog = assertableLogProvider.getLog("diagnostics");
        errorLog = assertableLogProvider.getLog("error");
        diagnosticsLogger = diagnosticsLog::info;
    }

    @Test
    void shouldDumpIdUsage() {
        for (int i = 0; i < 10; i++) {
            node();
        }
        store();

        DiagnosticsManager.dump(new Diagnostics.Id(stores), errorLog, diagnosticsLogger);
        assertThat(assertableLogProvider)
                .containsMessages("[ Id usage ]")
                .containsMessages("X1[block.x1.db]: used=10 high=9")
                .containsMessages("XD_NODE[block.node.xd.db]:")
                .containsMessages("XD_RELATIONSHIP[block.relationship.xd.db]:")
                .containsMessages("BIG_PROPERTY_VALUE[block.big_values.db]:")
                .containsMessages("LABEL_TOKEN[block.token.label.db]:")
                .containsMessages("PROPERTY_KEY_TOKEN[block.token.property_key.db]:")
                .containsMessages("RELATIONSHIP_TYPE_TOKEN[block.token.relationship_type.db]:")
                .containsMessages("MAPPED_RELATIONSHIP[block.relationship.map.db]:");
    }

    @Test
    void shouldDumpMetadata() {
        DiagnosticsManager.dump(new Diagnostics.Metadata(stores), errorLog, diagnosticsLogger);
        assertThat(assertableLogProvider)
                .containsMessages("[ Metadata ]")
                .containsMessages("STORE ID (Store ID):")
                .containsMessages(
                        "EXTERNAL_STORE_UUID (Database identifier exposed as external store identity. Generated on creation and never updated):")
                .containsMessages("DATABASE_ID (The last used DatabaseId for this database):");
    }
}
