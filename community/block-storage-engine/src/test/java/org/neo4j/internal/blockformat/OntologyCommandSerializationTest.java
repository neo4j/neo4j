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

import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.wal.InMemoryClosableChannel;

class OntologyCommandSerializationTest {
    @ParameterizedTest
    @EnumSource(
            value = KernelVersion.class,
            names = {"V2026_08", "V2026_10", "V2026_11"})
    void shouldRejectWritingBeforeOntologyKernelVersion(KernelVersion kernelVersion) {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
        var command = new BlockCommand.OntologyCommand(serialization, null, "x");

        assertThatThrownBy(() -> command.serialize(new InMemoryClosableChannel()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Unsupported in this version");
    }

    @Test
    void shouldUseSerializationCarryingTheCommandForOntologyKernelVersion() {
        assertThat(KernelVersion.VERSION_ONTOLOGY_STORE).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
        assertThat(BlockCommandReaderFactory.INSTANCE.get(KernelVersion.GLORIOUS_FUTURE))
                .isInstanceOf(BlockCommandSerializationGloriousFuture.class);
    }

    @Test
    void shouldRejectNegativeStringLengthOtherThanNull() throws IOException {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(KernelVersion.GLORIOUS_FUTURE);
        var channel = new InMemoryClosableChannel();
        channel.putInt(-2);
        channel.putInt(-1);

        assertThatThrownBy(() -> serialization.readOntologyCommand(channel, EmptyMemoryTracker.INSTANCE))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("-2");
    }

    @Test
    void shouldMaskValuesInToString() {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(KernelVersion.GLORIOUS_FUTURE);
        var command = new BlockCommand.OntologyCommand(serialization, null, "secret");

        assertThat(command.toString()).isEqualTo("Ontology[before:null, after:secret]");
        assertThat(command.toString(org.neo4j.string.Mask.YES)).doesNotContain("secret");
    }
}
