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
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Set;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;

public final class OntologyStore {
    private final FileSystemAbstraction fs;
    private final Path file;
    private volatile String value;

    private OntologyStore(FileSystemAbstraction fs, Path file, String value) {
        this.fs = fs;
        this.file = file;
        this.value = value;
    }

    // A torn file is decoded leniently; recovery replays the command that was being applied and overwrites it.
    static OntologyStore open(FileSystemAbstraction fs, Path file) throws IOException {
        if (!fs.fileExists(file)) {
            return new OntologyStore(fs, file, null);
        }
        byte[] bytes;
        try (InputStream in = fs.openAsInputStream(file)) {
            bytes = in.readAllBytes();
        }
        return new OntologyStore(fs, file, normalize(new String(bytes, UTF_8)));
    }

    public String get() {
        return value;
    }

    public synchronized void write(String newValue) throws IOException {
        String normalized = normalize(newValue);
        boolean created = !fs.fileExists(file);
        byte[] bytes = normalized == null ? new byte[0] : normalized.getBytes(UTF_8);
        try (StoreChannel channel = fs.open(file, Set.of(CREATE, WRITE, TRUNCATE_EXISTING))) {
            channel.writeAll(ByteBuffer.wrap(bytes));
            channel.force(false);
        }
        if (created) {
            fs.tryForceDirectory(file.getParent());
        }
        value = normalized;
    }

    static String normalize(String value) {
        return value == null || value.isEmpty() ? null : value;
    }
}
