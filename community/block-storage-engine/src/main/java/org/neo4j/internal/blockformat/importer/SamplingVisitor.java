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
package org.neo4j.internal.blockformat.importer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;

/**
 * Base of the sampling visitors: accumulates entity/property counts and property sizes of sampled rows. Since
 * creating tokens is too early during sampling, tokens aren't bound to real ids.
 */
abstract class SamplingVisitor implements CsvAllColumnsReader.RowVisitor {
    private final BlockPropertySizeCalculator propertySizeCalculator;
    private final Collection<Value> propertiesValues = new ArrayList<>();
    private long entityCount;
    private long propertyCount;
    private long propertySize;
    // Node visitors count a row's labels into the sample's label count; relationship rows contribute nothing.
    // A row's own labels and its file group's additional labels collapse, like the real node visitors do.
    private final Set<String> currentRowLabels = new LinkedHashSet<>();
    private long labelCount;

    SamplingVisitor(BlockPropertySizeCalculator propertySizeCalculator) {
        this.propertySizeCalculator = propertySizeCalculator;
    }

    final Sample sample() {
        return new Sample(entityCount, propertyCount, propertySize, labelCount);
    }

    protected final void addLabels(String[] labels) {
        currentRowLabels.addAll(Arrays.asList(labels));
    }

    @Override
    public void endOfRow(String source, long lineNumber) {
        entityCount++;
        propertyCount += propertiesValues.size();
        propertySize += propertySizeCalculator.calculateSize(propertiesValues);
        labelCount += currentRowLabels.size();
        clearRow();
    }

    @Override
    public void abortRow() {
        clearRow();
    }

    @Override
    public final void visitProperty(int propertyId, Value value) {
        propertiesValues.add(value);
    }

    @Override
    public final int[] propertyIdsForHeaderEntries(Header.Entry[] entries) {
        // Sampling creates no tokens: property columns map to 0, all other columns to NO_TOKEN.
        // processProperty reads this array to find the property columns.
        int[] ids = new int[entries.length];
        Arrays.fill(ids, TokenConstants.NO_TOKEN);
        for (int i = 0; i < entries.length; i++) {
            if (CsvNodePropertyColumnReader.isPropertyEntry(entries[i])) {
                ids[i] = 0;
            }
        }
        return ids;
    }

    private void clearRow() {
        currentRowLabels.clear();
        propertiesValues.clear();
    }
}

final class NodeSamplingVisitor extends SamplingVisitor implements CsvNodeAllColumnsReader.RowVisitor {
    NodeSamplingVisitor(BlockPropertySizeCalculator propertySizeCalculator) {
        super(propertySizeCalculator);
    }

    @Override
    public void visitLabels(String[] labels) {
        addLabels(labels);
    }

    @Override
    public void visit(String id, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visit(long id, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visitAnonymousNode(org.neo4j.batchimport.api.input.Group group) {}
}

final class RelationshipSamplingVisitor extends SamplingVisitor implements CsvRelationshipAllColumnsReader.RowVisitor {
    private boolean visitedType;

    RelationshipSamplingVisitor(BlockPropertySizeCalculator propertySizeCalculator) {
        super(propertySizeCalculator);
    }

    @Override
    public void visitStartId(String startId, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visitStartId(long startId, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visitEndId(String endId, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visitEndId(long endId, org.neo4j.batchimport.api.input.Group group) {}

    @Override
    public void visitType(String type) {
        visitedType = true;
    }

    @Override
    public boolean hasVisitedTypeDuringCurrentRow() {
        return visitedType;
    }

    @Override
    public void endOfRow(String source, long lineNumber) {
        super.endOfRow(source, lineNumber);
        visitedType = false;
    }

    @Override
    public void abortRow() {
        super.abortRow();
        visitedType = false;
    }
}
