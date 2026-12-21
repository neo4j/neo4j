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

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.logging.InternalLog;
import org.neo4j.values.storable.BooleanArray;
import org.neo4j.values.storable.BooleanValue;
import org.neo4j.values.storable.FloatingPointArray;
import org.neo4j.values.storable.FloatingPointValue;
import org.neo4j.values.storable.IntegralArray;
import org.neo4j.values.storable.IntegralValue;
import org.neo4j.values.storable.TextArray;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * The class stores and counts as written on clean shutdown. Layout: magic, binding identity (filter, version,
 * settings), declared node keys, last committed transaction id, node classes (inputs per class id), class id per
 * node up to the high id, node count cells; then declared relationship keys, relationship classes, (id, class) per
 * relationship, relationship count cells.
 * Supported input types: strings, integral and floating point numbers, booleans, and arrays of them. Any other type
 * skips the write, and the next start rebuilds.
 */
final class ClassStoreFile {
    private static final int MAGIC = 0x56495333; // "VIS3"

    private ClassStoreFile() {}

    static void write(FileSystemAbstraction fs, Path file, FilterBinding binding, long lastTx, InternalLog log) {
        try (DataOutputStream out =
                new DataOutputStream(new BufferedOutputStream(fs.openAsOutputStream(file, false), 1 << 16))) {
            out.writeInt(MAGIC);
            out.writeUTF(binding.identity());
            String[] keys = binding.nodeClasses().keys();
            out.writeInt(keys.length);
            for (String key : keys) {
                out.writeUTF(key);
            }
            out.writeLong(lastTx);
            ClassTable classes = binding.nodeClasses();
            int size = classes.size();
            out.writeInt(size);
            for (int id = ClassTable.FIRST; id < size; id++) {
                for (Value value : classes.inputs(id)) {
                    writeValue(out, value);
                }
            }
            NodeClassStore store = binding.classStore();
            long highId = store.highId();
            out.writeLong(highId);
            for (long nodeId = 0; nodeId <= highId; nodeId++) {
                out.writeInt(store.get(nodeId));
            }
            long[] cells = {0};
            binding.counts().forEach((cell, count) -> cells[0]++);
            out.writeLong(cells[0]);
            IOException[] failure = {null};
            binding.counts().forEach((cell, count) -> {
                try {
                    out.writeLong(cell);
                    out.writeLong(count);
                } catch (IOException e) {
                    failure[0] = e;
                }
            });
            if (failure[0] != null) {
                throw failure[0];
            }
            writeRelationships(out, binding);
        } catch (IOException | IllegalArgumentException e) {
            log.warn("Could not write visibility classes; they will be rebuilt on next start", e);
            try {
                fs.deleteFile(file);
            } catch (IOException ignored) {
                // a partial file fails its own checks on load
            }
        }
    }

    /** @return {@code true} if the file matched this filter and store and was loaded. */
    static boolean load(FileSystemAbstraction fs, Path file, FilterBinding binding, long lastTx, InternalLog log) {
        if (!fs.fileExists(file)) {
            log.info("No visibility class file; rebuilding visibility classes");
            return false;
        }
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(fs.openAsInputStream(file), 1 << 16))) {
            if (in.readInt() != MAGIC || !in.readUTF().equals(binding.identity())) {
                log.info("Visibility class file is from another binding or filter version; rebuilding");
                return false;
            }
            String[] keys = new String[in.readInt()];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = in.readUTF();
            }
            if (!Arrays.equals(keys, binding.nodeClasses().keys())) {
                log.info("Visibility class file has other declared inputs; rebuilding");
                return false;
            }
            if (in.readLong() != lastTx) {
                log.info("Visibility class file does not match the last committed transaction; rebuilding");
                return false;
            }
            ClassTable classes = binding.nodeClasses();
            int size = in.readInt();
            for (int id = ClassTable.FIRST; id < size; id++) {
                Value[] inputs = new Value[classes.keyCount()];
                for (int i = 0; i < inputs.length; i++) {
                    inputs[i] = readValue(in);
                }
                classes.restore(id, inputs);
            }
            NodeClassStore store = binding.classStore();
            long highId = in.readLong();
            for (long nodeId = 0; nodeId <= highId; nodeId++) {
                store.set(nodeId, in.readInt());
            }
            long cells = in.readLong();
            for (long i = 0; i < cells; i++) {
                binding.counts().restore(in.readLong(), in.readLong());
            }
            if (!loadRelationships(in, binding)) {
                log.info("Visibility class file has other declared relationship inputs; rebuilding");
                return false;
            }
            log.info(
                    "Loaded visibility classes: %d node classes, node high id %d, %d relationships",
                    size - ClassTable.FIRST,
                    highId,
                    binding.relationshipClassStore().size());
            return true;
        } catch (IOException | RuntimeException e) {
            log.warn("Could not read visibility class file; rebuilding", e);
            return false;
        }
    }

    private static void writeRelationships(DataOutputStream out, FilterBinding binding) throws IOException {
        ClassTable classes = binding.relationshipClasses();
        String[] keys = classes.keys();
        out.writeInt(keys.length);
        for (String key : keys) {
            out.writeUTF(key);
        }
        int size = classes.size();
        out.writeInt(size);
        for (int id = ClassTable.FIRST; id < size; id++) {
            for (Value value : classes.inputs(id)) {
                writeValue(out, value);
            }
        }
        RelationshipClassStore store = binding.relationshipClassStore();
        out.writeLong(store.size());
        IOException[] failure = {null};
        store.forEach((relationshipId, classId) -> {
            try {
                out.writeLong(relationshipId);
                out.writeInt(classId);
            } catch (IOException e) {
                failure[0] = e;
            }
        });
        out.writeUTF(binding.relationshipCounts().state().name());
        long[] cells = {0};
        binding.relationshipCounts().forEach((cell, count) -> cells[0]++);
        out.writeLong(cells[0]);
        binding.relationshipCounts().forEach((cell, count) -> {
            try {
                out.writeInt(cell.type());
                out.writeInt(cell.relationshipClass());
                out.writeInt(cell.startClass());
                out.writeInt(cell.endClass());
                out.writeLong(count);
            } catch (IOException e) {
                failure[0] = e;
            }
        });
        if (failure[0] != null) {
            throw failure[0];
        }
    }

    private static boolean loadRelationships(DataInputStream in, FilterBinding binding) throws IOException {
        ClassTable classes = binding.relationshipClasses();
        String[] keys = new String[in.readInt()];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = in.readUTF();
        }
        if (!Arrays.equals(keys, classes.keys())) {
            return false;
        }
        int size = in.readInt();
        for (int id = ClassTable.FIRST; id < size; id++) {
            Value[] inputs = new Value[classes.keyCount()];
            for (int i = 0; i < inputs.length; i++) {
                inputs[i] = readValue(in);
            }
            classes.restore(id, inputs);
        }
        RelationshipClassStore store = binding.relationshipClassStore();
        long entries = in.readLong();
        for (long i = 0; i < entries; i++) {
            store.set(in.readLong(), in.readInt());
        }
        RelationshipClassCounts.State state = RelationshipClassCounts.State.valueOf(in.readUTF());
        long cells = in.readLong();
        for (long i = 0; i < cells; i++) {
            RelationshipClassCounts.Cell cell =
                    new RelationshipClassCounts.Cell(in.readInt(), in.readInt(), in.readInt(), in.readInt());
            binding.relationshipCounts().restore(cell, in.readLong());
        }
        binding.relationshipCounts().restoreState(state);
        return true;
    }

    private static void writeValue(DataOutputStream out, Value value) throws IOException {
        if (value == null || value == Values.NO_VALUE) {
            out.writeByte(0);
        } else if (value instanceof TextValue text) {
            out.writeByte(1);
            out.writeUTF(text.stringValue());
        } else if (value instanceof IntegralValue integral) {
            out.writeByte(2);
            out.writeLong(integral.longValue());
        } else if (value instanceof FloatingPointValue floating) {
            out.writeByte(3);
            out.writeDouble(floating.doubleValue());
        } else if (value instanceof BooleanValue bool) {
            out.writeByte(4);
            out.writeBoolean(bool.booleanValue());
        } else if (value instanceof TextArray array) {
            out.writeByte(5);
            out.writeInt(array.intSize());
            for (int i = 0; i < array.intSize(); i++) {
                out.writeUTF(array.stringValue(i).stringValue());
            }
        } else if (value instanceof IntegralArray array) {
            out.writeByte(6);
            out.writeInt(array.intSize());
            for (int i = 0; i < array.intSize(); i++) {
                out.writeLong(array.longValue(i));
            }
        } else if (value instanceof FloatingPointArray array) {
            out.writeByte(7);
            out.writeInt(array.intSize());
            for (int i = 0; i < array.intSize(); i++) {
                out.writeDouble(array.doubleValue(i));
            }
        } else if (value instanceof BooleanArray array) {
            out.writeByte(8);
            out.writeInt(array.intSize());
            for (int i = 0; i < array.intSize(); i++) {
                out.writeBoolean(array.booleanValue(i));
            }
        } else {
            throw new IllegalArgumentException("Unsupported declared input type " + value.getTypeName());
        }
    }

    private static Value readValue(DataInputStream in) throws IOException {
        int type = in.readByte();
        switch (type) {
            case 0:
                return Values.NO_VALUE;
            case 1:
                return Values.stringValue(in.readUTF());
            case 2:
                return Values.longValue(in.readLong());
            case 3:
                return Values.doubleValue(in.readDouble());
            case 4:
                return Values.booleanValue(in.readBoolean());
            case 5: {
                String[] a = new String[in.readInt()];
                for (int i = 0; i < a.length; i++) {
                    a[i] = in.readUTF();
                }
                return Values.stringArray(a);
            }
            case 6: {
                long[] a = new long[in.readInt()];
                for (int i = 0; i < a.length; i++) {
                    a[i] = in.readLong();
                }
                return Values.longArray(a);
            }
            case 7: {
                double[] a = new double[in.readInt()];
                for (int i = 0; i < a.length; i++) {
                    a[i] = in.readDouble();
                }
                return Values.doubleArray(a);
            }
            case 8: {
                boolean[] a = new boolean[in.readInt()];
                for (int i = 0; i < a.length; i++) {
                    a[i] = in.readBoolean();
                }
                return Values.booleanArray(a);
            }
            default:
                throw new IOException("Unknown value type " + type);
        }
    }
}
