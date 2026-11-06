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

import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.kernel.api.Upgrade;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.txstate.EntityChange;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.values.storable.ValueTuple;

class ExceptionReportingCommandCreator extends TxStateVisitor.Delegator {
    private final InternalErrorTracer tracer;

    ExceptionReportingCommandCreator(TxStateVisitor actual, InternalErrorTracer tracer) {
        super(actual);
        this.tracer = tracer;
    }

    @Override
    public void visitCreatedNode(long id) {
        try {
            super.visitCreatedNode(id);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitDeletedNode(long id) {
        try {
            super.visitDeletedNode(id);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitRelationshipModifications(RelationshipModifications modifications)
            throws ConstraintValidationException {
        try {
            super.visitRelationshipModifications(modifications);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitNodePropertyChanges(long id, Iterable<StorageProperty> added, IntIterable removed)
            throws ConstraintValidationException {
        try {
            super.visitNodePropertyChanges(id, added, removed);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitNodeLabelChanges(long id, IntSet added, IntSet removed) throws ConstraintValidationException {
        try {
            super.visitNodeLabelChanges(id, added, removed);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitAddedIndex(IndexDescriptor index) throws KernelException {
        try {
            super.visitAddedIndex(index);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitRemovedIndex(IndexDescriptor index) {
        try {
            super.visitRemovedIndex(index);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitAddedConstraint(ConstraintDescriptor constraint) throws KernelException {
        try {
            super.visitAddedConstraint(constraint);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitRemovedConstraint(ConstraintDescriptor constraint) {
        try {
            super.visitRemovedConstraint(constraint);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitCreatedLabelToken(long id, String name, boolean internal) {
        try {
            super.visitCreatedLabelToken(id, name, internal);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitCreatedPropertyKeyToken(long id, String name, boolean internal) {
        try {
            super.visitCreatedPropertyKeyToken(id, name, internal);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitCreatedRelationshipTypeToken(long id, String name, boolean internal) {
        try {
            super.visitCreatedRelationshipTypeToken(id, name, internal);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitValueIndexUpdate(
            IndexDescriptor descriptor, long entityId, ValueTuple values, EntityChange entityChange) {
        try {
            super.visitValueIndexUpdate(descriptor, entityId, values, entityChange);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitKernelUpgrade(Upgrade.KernelUpgrade kernelUpgrade) {
        try {
            super.visitKernelUpgrade(kernelUpgrade);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitCreateVectorStore(VectorStoreIdType vectorStoreToCreate) {
        try {
            super.visitCreateVectorStore(vectorStoreToCreate);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitOntologyChange(String after) {
        try {
            super.visitOntologyChange(after);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void visitLockNodesIfBothDense(long nodeA, long nodeB) {
        try {
            super.visitLockNodesIfBothDense(nodeA, nodeB);
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void finishVisit() throws KernelException {
        try {
            super.finishVisit();
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public void close() throws KernelException {
        try {
            super.close();
        } catch (Throwable throwable) {
            tracer.traceWriteError(throwable);
            throw throwable;
        }
    }
}
