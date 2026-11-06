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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
class OntologyStoreTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    private Path file;

    @BeforeEach
    void setUp() {
        file = directory.homePath().resolve("block.ontology.db");
    }

    @Test
    void shouldBeNullWhenFileIsMissing() throws IOException {
        assertThat(OntologyStore.open(fs, file).get()).isNull();
        assertThat(fs.fileExists(file)).isFalse();
    }

    @Test
    void shouldPersistWrittenValueAcrossReopen() throws IOException {
        var value = "första ontologin ✓ 𝄞";
        var store = OntologyStore.open(fs, file);
        store.write(value);

        assertThat(store.get()).isEqualTo(value);
        try (var in = fs.openAsInputStream(file)) {
            assertThat(in.readAllBytes()).isEqualTo(value.getBytes(UTF_8));
        }
        assertThat(OntologyStore.open(fs, file).get()).isEqualTo(value);
    }

    @Test
    void shouldReplaceWholeValueWithShorterOne() throws IOException {
        var store = OntologyStore.open(fs, file);
        store.write("a much longer ontology value");
        store.write("short");

        assertThat(OntologyStore.open(fs, file).get()).isEqualTo("short");
    }

    @Test
    void shouldClearByTruncatingForNullAndEmpty() throws IOException {
        var store = OntologyStore.open(fs, file);
        store.write("value");
        store.write(null);

        assertThat(store.get()).isNull();
        assertThat(fs.fileExists(file)).isTrue();
        assertThat(fs.getFileSize(file)).isZero();
        assertThat(OntologyStore.open(fs, file).get()).isNull();

        store.write("value");
        store.write("");
        assertThat(store.get()).isNull();
        assertThat(fs.getFileSize(file)).isZero();
    }

    @Test
    void shouldLoadLargeValue() throws IOException {
        var value = "x".repeat(1024 * 1024);
        OntologyStore.open(fs, file).write(value);

        assertThat(OntologyStore.open(fs, file).get()).isEqualTo(value);
    }

    @Test
    void shouldNotThrowOnTornOrInvalidContent() throws IOException {
        try (var channel = fs.write(file)) {
            channel.writeAll(ByteBuffer.wrap(new byte[] {'a', (byte) 0xC3}));
        }

        assertThat(OntologyStore.open(fs, file).get()).startsWith("a");
    }
}
