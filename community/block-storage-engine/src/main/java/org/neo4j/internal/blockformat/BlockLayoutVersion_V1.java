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

import static org.neo4j.internal.blockformat.BlockFormatVersion.MASK;
import static org.neo4j.internal.blockformat.BlockFormatVersion.UNKNOWN;
import static org.neo4j.internal.blockformat.BlockFormatVersion.V1;

import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees.Mutator;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.Reference;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueGroup;

public class BlockLayoutVersion_V1 implements BlockLayoutVersion {
    public static final BlockLayoutVersion_V1 INSTANCE = new BlockLayoutVersion_V1();
    private static final LayoutBasedCursorSelector CURSORS = new LayoutBasedCursorSelector() {

        @Override
        public BlockNodeCursor nodeCursor(
                InternalErrorTracer errorTracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                BlockNodeCursor.BlockCursorType cursorType) {
            return errorTracer == InternalErrorTracer.NO_TRACER
                    ? new BlockNodeCursor(
                            stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, cursorType)
                    : new ExceptionReportingBlockNodeCursor(
                            errorTracer,
                            stores,
                            cursorAccessPatternTracer,
                            cursorContext,
                            storeCursors,
                            memoryTracker,
                            cursorType);
        }

        @Override
        public BlockPropertyCursor propertyCursor(
                InternalErrorTracer errorTracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker) {
            return errorTracer == InternalErrorTracer.NO_TRACER
                    ? new BlockPropertyCursor(
                            stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, this)
                    : new ExceptionReportingBlockPropertyCursor(
                            errorTracer,
                            stores,
                            cursorAccessPatternTracer,
                            cursorContext,
                            storeCursors,
                            memoryTracker,
                            this);
        }

        @Override
        public BlockRelationshipTraversalCursor relationshipTraversalCursor(
                InternalErrorTracer errorTracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker) {
            return errorTracer == InternalErrorTracer.NO_TRACER
                    ? new BlockRelationshipTraversalCursor(
                            stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker)
                    : new ExceptionReportingBlockRelationshipTraversalCursor(
                            errorTracer, stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
        }

        @Override
        public BlockRelationshipScanCursor relationshipScanCursor(
                InternalErrorTracer errorTracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker) {
            return errorTracer == InternalErrorTracer.NO_TRACER
                    ? new BlockRelationshipScanCursor(
                            stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, this)
                    : new ExceptionReportingBlockRelationshipScanCursor(
                            errorTracer,
                            stores,
                            cursorAccessPatternTracer,
                            cursorContext,
                            storeCursors,
                            memoryTracker,
                            this);
        }
    };

    protected BlockLayoutVersion_V1() {}

    @Override
    public int majorVersion() {
        return 1;
    }

    @Override
    public BlockFormatVersion versionOrUnknown(byte versionByte) {
        versionByte = (byte) (versionByte & MASK);
        return versionByte == V1.versionByte ? V1 : UNKNOWN;
    }

    @Override
    public BlockFormatVersion latestSupportedVersion(KernelVersion kernelVersion) {
        return switch (kernelVersion) {
            case V4_0, V4_2, V4_3_D4, V4_4, V5_0, V5_7, V5_8, V5_9, V5_10, V5_11, V5_12, V5_13 -> UNKNOWN;
            case V5_14,
                    V5_15,
                    V5_18,
                    V5_19,
                    V5_20,
                    V5_22,
                    V5_23,
                    V5_25,
                    V2025_04,
                    V2025_05,
                    V2025_07,
                    V2025_08,
                    V2025_09,
                    V2025_10,
                    V2025_11,
                    V2026_01,
                    V2026_02,
                    V2026_06,
                    V2026_07,
                    V2026_08,
                    V2026_10,
                    V2026_11,
                    GLORIOUS_FUTURE -> V1;
            // Please don't introduce a default case. Lacking default will force explicit decisions to be made.
        };
    }

    @Override
    public BlockFormatVersion version(byte versionByte) {
        BlockFormatVersion version = versionOrUnknown(versionByte);
        assertValidVersion(version);
        return version;
    }

    @Override
    public boolean validVersion(BlockFormatVersion version) {
        return version == V1;
    }

    @Override
    public void assertValidVersion(BlockFormatVersion version) {
        assert validVersion(version) : "Not a valid version. Was " + version;
    }

    @Override
    public LayoutBasedCursorSelector cursorSelector() {
        return CURSORS;
    }

    private static class ExceptionReportingBlockNodeCursor extends BlockNodeCursor {
        private final InternalErrorTracer tracer;

        public ExceptionReportingBlockNodeCursor(
                InternalErrorTracer tracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                BlockCursorType cursorType) {
            super(stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, cursorType);
            this.tracer = tracer;
        }

        @Override
        public boolean next() {
            try {
                return super.next();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean hasProperties() {
            try {
                return super.hasProperties();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void properties(StoragePropertyCursor propertyCursor, PropertySelection propertySelection) {
            try {
                super.properties(propertyCursor, propertySelection);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public int[] labels() {
            try {
                return super.labels();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean hasLabel(int label) {
            try {
                return super.hasLabel(label);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean hasLabel() {
            try {
                return super.hasLabel();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void relationships(
                StorageRelationshipTraversalCursor traversalCursor,
                RelationshipSelection selection,
                boolean includeChangesFromThisTransaction) {
            try {
                super.relationships(traversalCursor, selection, includeChangesFromThisTransaction);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void relationshipsTo(
                StorageRelationshipTraversalCursor traversalCursor,
                RelationshipSelection selection,
                long neighbourNodeReference) {
            try {
                super.relationshipsTo(traversalCursor, selection, neighbourNodeReference);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public int[] relationshipTypes() {
            try {
                return super.relationshipTypes();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void degrees(RelationshipSelection selection, Mutator degrees) {
            try {
                super.degrees(selection, degrees);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean supportsFastDegreeLookup() {
            try {
                return super.supportsFastDegreeLookup();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }
    }

    private static class ExceptionReportingBlockPropertyCursor extends BlockPropertyCursor {
        private final InternalErrorTracer tracer;

        public ExceptionReportingBlockPropertyCursor(
                InternalErrorTracer tracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                LayoutBasedCursorSelector cursorSelector) {
            super(stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, cursorSelector);
            this.tracer = tracer;
        }

        @Override
        public boolean next() {
            try {
                return super.next();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void initNodeProperties(StorageNodeCursor nodeCursor, PropertySelection selection) {
            try {
                super.initNodeProperties(nodeCursor, selection);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void initNodeProperties(Reference reference, PropertySelection selection, long ownerReference) {
            try {
                super.initNodeProperties(reference, selection, ownerReference);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void initRelationshipProperties(Reference reference, PropertySelection selection, long ownerReference) {
            try {
                super.initRelationshipProperties(reference, selection, ownerReference);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void initRelationshipProperties(
                StorageRelationshipCursor relationshipCursor, PropertySelection selection) {
            try {
                super.initRelationshipProperties(relationshipCursor, selection);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public int propertyKey() {
            try {
                return super.propertyKey();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public ValueGroup propertyType() {
            try {
                return super.propertyType();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public Value propertyValue() {
            try {
                return super.propertyValue();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }
    }

    private static class ExceptionReportingBlockRelationshipTraversalCursor extends BlockRelationshipTraversalCursor {
        private final InternalErrorTracer tracer;

        public ExceptionReportingBlockRelationshipTraversalCursor(
                InternalErrorTracer tracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker) {
            super(stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
            this.tracer = tracer;
        }

        @Override
        public boolean hasProperties() {
            try {
                return super.hasProperties();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public Reference propertiesReference() {
            try {
                return super.propertiesReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void properties(StoragePropertyCursor propertyCursor, PropertySelection selection) {
            try {
                super.properties(propertyCursor, selection);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public Reference relationshipReference() {
            try {
                return super.relationshipReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean next() {
            try {
                return super.next();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public void init(
                long nodeId,
                long reference,
                RelationshipSelection selection,
                boolean includeChangesFromThisTransaction) {
            try {
                super.init(nodeId, reference, selection, includeChangesFromThisTransaction);
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }
    }

    private static class ExceptionReportingBlockRelationshipScanCursor extends BlockRelationshipScanCursor {
        private final InternalErrorTracer tracer;

        ExceptionReportingBlockRelationshipScanCursor(
                InternalErrorTracer tracer,
                Stores stores,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                LayoutBasedCursorSelector cursorSelector) {
            super(stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker, cursorSelector);
            this.tracer = tracer;
        }

        @Override
        public boolean next() {
            try {
                return super.next();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public int type() {
            try {
                return super.type();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public long sourceNodeReference() {
            try {
                return super.sourceNodeReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public long targetNodeReference() {
            try {
                return super.targetNodeReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public boolean hasProperties() {
            try {
                return super.hasProperties();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public Reference propertiesReference() {
            try {
                return super.propertiesReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }

        @Override
        public long entityReference() {
            try {
                return super.entityReference();
            } catch (Throwable throwable) {
                tracer.traceReadError(throwable);
                throw throwable;
            }
        }
    }
}
