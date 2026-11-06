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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.NodeFormat.X1_HEADER_LABELS_SIZE_MARK_HUGE;
import static org.neo4j.internal.blockformat.NodeFormat.X1_HEADER_LABELS_SIZE_MARK_NONE;
import static org.neo4j.internal.blockformat.NodeFormat.buildNodeX1DataHeader;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderHasHugeLabels;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderHasHugeProperties;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderLabelsSize;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderNodeHasXLabels;
import static org.neo4j.internal.blockformat.NodeFormat.nodeX1HeaderPropertiesSize;
import static org.neo4j.internal.blockformat.NodeFormat.readNodeX1DataHeader;
import static org.neo4j.internal.blockformat.NodeFormat.writeNodeX1DataHeader;

import org.junit.jupiter.api.Test;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class NodeFormatTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldWriteAndReadSaneX1Header() {
        // given
        var hasHugeLabels = random.nextBoolean();
        var hasHugeProperties = random.nextBoolean();
        var xLabelsSize = hasHugeLabels ? 0 : random.nextInt(126);
        var propertiesSize = hasHugeProperties ? 0 : random.nextInt(128);
        var hasXLabels = !hasHugeLabels && (xLabelsSize != 0 || random.nextBoolean());
        var data = new byte[100];

        // when
        var header = buildNodeX1DataHeader(xLabelsSize, propertiesSize, hasHugeLabels, hasHugeProperties, hasXLabels);
        writeNodeX1DataHeader(BlockByteBuffer.wrap(data), header);

        // then
        assertHeader(header, xLabelsSize, propertiesSize, hasHugeLabels, hasHugeProperties, hasXLabels);
        var readHeader = readNodeX1DataHeader(BlockByteBuffer.wrap(data));
        assertHeader(readHeader, xLabelsSize, propertiesSize, hasHugeLabels, hasHugeProperties, hasXLabels);
    }

    @Test
    void shouldFailOnInvalidX1Header() {
        // when/then
        assertThatThrownBy(() -> buildNodeX1DataHeader(128, 0, false, false, true))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(X1_HEADER_LABELS_SIZE_MARK_HUGE, 0, false, false, true))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(X1_HEADER_LABELS_SIZE_MARK_NONE, 0, false, false, true))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(0, 129, false, false, false))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(10, 0, true, false, true))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(10, 0, true, false, false))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> buildNodeX1DataHeader(0, 10, false, true, false))
                .isInstanceOf(AssertionError.class);
    }

    private void assertHeader(
            short header,
            int labelsSize,
            int propertiesSize,
            boolean hasHugeLabels,
            boolean hasHugeProperties,
            boolean hasXLabels) {
        assertThat(nodeX1HeaderLabelsSize(header)).isEqualTo(labelsSize);
        assertThat(nodeX1HeaderPropertiesSize(header)).isEqualTo(propertiesSize);
        assertThat(nodeX1HeaderHasHugeLabels(header)).isEqualTo(hasHugeLabels);
        assertThat(nodeX1HeaderHasHugeProperties(header)).isEqualTo(hasHugeProperties);
        assertThat(nodeX1HeaderNodeHasXLabels(header)).isEqualTo(hasXLabels);
    }
}
