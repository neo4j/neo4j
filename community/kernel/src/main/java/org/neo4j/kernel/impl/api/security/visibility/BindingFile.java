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
package org.neo4j.kernel.impl.api.security.visibility;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.api.security.visibility.FilterConfig;

/**
 * The database's filter binding as stored by {@code db.visibility.bind}: the filter name and the binding's settings.
 *
 * <p>Reference implementation limit: the binding is a file in the database directory. A production version would
 * keep it in the system database, managed with administration commands, so that it replicates across a cluster and
 * shows in {@code SHOW} output.
 */
final class BindingFile {
    static final String FILE_NAME = "neostore.visibilitybinding";
    private static final int MAGIC = 0x56494231; // "VIB1"

    record StoredBinding(String name, FilterConfig config) {}

    private BindingFile() {}

    static StoredBinding read(FileSystemAbstraction fs, Path file) throws IOException {
        if (!fs.fileExists(file)) {
            return null;
        }
        try (DataInputStream in = new DataInputStream(fs.openAsInputStream(file))) {
            if (in.readInt() != MAGIC) {
                throw new IOException("Not a visibility binding file: " + file);
            }
            String name = in.readUTF();
            int entries = in.readInt();
            Map<String, Object> settings = new LinkedHashMap<>();
            for (int i = 0; i < entries; i++) {
                String key = in.readUTF();
                settings.put(key, readValue(in));
            }
            return new StoredBinding(name, new FilterConfig(settings));
        }
    }

    static void write(FileSystemAbstraction fs, Path file, String name, FilterConfig config) throws IOException {
        Path temp = file.resolveSibling(file.getFileName() + ".tmp");
        try (DataOutputStream out = new DataOutputStream(fs.openAsOutputStream(temp, false))) {
            out.writeInt(MAGIC);
            out.writeUTF(name);
            out.writeInt(config.settings().size());
            for (Map.Entry<String, Object> e : config.settings().entrySet()) {
                out.writeUTF(e.getKey());
                writeValue(out, e.getValue());
            }
        }
        fs.renameFile(temp, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    static void delete(FileSystemAbstraction fs, Path file) throws IOException {
        fs.deleteFile(file);
    }

    /** Settings accept strings, integers, floating point numbers, booleans, and lists of strings. */
    static FilterConfig normalize(Map<String, Object> settings) {
        Map<String, Object> normalized = new LinkedHashMap<>();
        if (settings != null) {
            for (Map.Entry<String, Object> e : settings.entrySet()) {
                Object v = e.getValue();
                if (v instanceof List<?> list) {
                    List<String> strings = new ArrayList<>();
                    for (Object item : list) {
                        strings.add(String.valueOf(item));
                    }
                    normalized.put(e.getKey(), List.copyOf(strings));
                } else if (v instanceof Integer || v instanceof Short || v instanceof Byte) {
                    normalized.put(e.getKey(), ((Number) v).longValue());
                } else if (v instanceof Float f) {
                    normalized.put(e.getKey(), f.doubleValue());
                } else if (v instanceof String || v instanceof Long || v instanceof Double || v instanceof Boolean) {
                    normalized.put(e.getKey(), v);
                } else if (v != null) {
                    throw new IllegalArgumentException("Unsupported setting type for '" + e.getKey() + "': "
                            + v.getClass().getSimpleName()
                            + ". Use strings, numbers, booleans or lists of strings.");
                }
            }
        }
        return new FilterConfig(normalized);
    }

    private static void writeValue(DataOutputStream out, Object v) throws IOException {
        if (v instanceof String s) {
            out.writeByte(1);
            out.writeUTF(s);
        } else if (v instanceof Long l) {
            out.writeByte(2);
            out.writeLong(l);
        } else if (v instanceof Double d) {
            out.writeByte(3);
            out.writeDouble(d);
        } else if (v instanceof Boolean b) {
            out.writeByte(4);
            out.writeBoolean(b);
        } else if (v instanceof List<?> list) {
            out.writeByte(5);
            out.writeInt(list.size());
            for (Object item : list) {
                out.writeUTF(String.valueOf(item));
            }
        } else {
            throw new IOException("Unsupported setting value " + v);
        }
    }

    private static Object readValue(DataInputStream in) throws IOException {
        int type = in.readByte();
        return switch (type) {
            case 1 -> in.readUTF();
            case 2 -> in.readLong();
            case 3 -> in.readDouble();
            case 4 -> in.readBoolean();
            case 5 -> {
                int n = in.readInt();
                List<String> list = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    list.add(in.readUTF());
                }
                yield List.copyOf(list);
            }
            default -> throw new IOException("Unknown setting type " + type);
        };
    }
}
