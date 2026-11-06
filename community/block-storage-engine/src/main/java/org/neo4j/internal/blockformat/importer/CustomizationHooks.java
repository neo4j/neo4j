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

import java.io.IOException;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.ImportHardwareValidator;
import org.neo4j.batchimport.api.PropertyValueLookup;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.collection.Dependencies;
import org.neo4j.common.DependencyResolver;
import org.neo4j.function.ThrowingFunction;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMappers;
import org.neo4j.memory.MemoryTracker;

/**
 * Basically a place-holder for injecting differences in behaviour for incremental import,
 * compared to that of a full import, while still running the same {@link BlockBatchImporterLogic}.
 * Ideally instead {@link BlockBatchImporterLogic} could be broken down into parts where each
 * part can be run with specific customized behaviour. But let's get to that later.
 *
 * <p>Instances are built via {@link #newBuilder()} — only non-default options need to be set.
 * {@link #INITIAL} is the all-defaults instance used for a fresh full import.
 */
public class CustomizationHooks {
    public static final CustomizationHooks INITIAL = newBuilder().build();

    private final ImportHardwareValidator hardwareValidator;
    private final ThrowingFunction<DependencyResolver, IdMapper, IOException> idMapperFactory;
    private final long firstIncrementalNodeId;
    private final long firstIncrementalMappedRelationshipId;
    private final boolean lazilyCreateNodes;
    private final boolean isInitialImport;

    protected CustomizationHooks(Builder builder) {
        this.hardwareValidator = builder.hardwareValidator;
        this.idMapperFactory = builder.idMapperFactory;
        this.firstIncrementalNodeId = builder.firstIncrementalNodeId;
        this.firstIncrementalMappedRelationshipId = builder.firstIncrementalMappedRelationshipId;
        this.lazilyCreateNodes = builder.lazilyCreateNodes;
        this.isInitialImport = builder.isInitialImport;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public static Builder newBuilder(CustomizationHooks of) {
        return new Builder()
                .hardwareValidator(of.hardwareValidator)
                .idMapperFactory(of.idMapperFactory)
                .firstIncrementalNodeId(of.firstIncrementalNodeId)
                .firstIncrementalMappedRelationshipId(of.firstIncrementalMappedRelationshipId)
                .lazilyCreateNodes(of.lazilyCreateNodes)
                .initialImport(of.isInitialImport);
    }

    IdMapper idMapper(
            Input input,
            Estimates estimates,
            Configuration importConfiguration,
            NumberArrayFactory numberArrayFactory,
            MemoryTracker memoryTracker,
            PropertyValueLookup propertyValueLookup,
            ThrowingSupplier<BlockBatchImporterLogic.IndexingContext, IOException> indexingContextSupplier)
            throws IOException {
        if (idMapperFactory != null) {
            return idMapperFactory.apply(Dependencies.dependenciesOf(indexingContextSupplier.get(), input));
        }

        return IdMappers.idMapper(
                input.idType(),
                numberArrayFactory,
                input.groups(),
                importConfiguration.strictNodeCheck(),
                memoryTracker,
                estimates.numberOfNodes(),
                propertyValueLookup);
    }

    ImportHardwareValidator hardwareValidator() {
        return hardwareValidator;
    }

    long firstIncrementalNodeId() {
        return firstIncrementalNodeId;
    }

    long firstIncrementalMappedRelationshipId() {
        return firstIncrementalMappedRelationshipId;
    }

    boolean lazilyCreateNodes() {
        return lazilyCreateNodes;
    }

    boolean isInitialImport() {
        return isInitialImport;
    }

    public static final class Builder {
        private ImportHardwareValidator hardwareValidator = ImportHardwareValidator.IGNORE;
        private ThrowingFunction<DependencyResolver, IdMapper, IOException> idMapperFactory = null;
        private long firstIncrementalNodeId = 0;
        private long firstIncrementalMappedRelationshipId = 0;
        private boolean lazilyCreateNodes = false;
        private boolean isInitialImport = true;

        private Builder() {}

        public Builder idMapperFactory(ThrowingFunction<DependencyResolver, IdMapper, IOException> idMapperFactory) {
            this.idMapperFactory = idMapperFactory;
            return this;
        }

        public Builder firstIncrementalNodeId(long firstIncrementalNodeId) {
            this.firstIncrementalNodeId = firstIncrementalNodeId;
            return this;
        }

        public Builder firstIncrementalMappedRelationshipId(long firstIncrementalMappedRelationshipId) {
            this.firstIncrementalMappedRelationshipId = firstIncrementalMappedRelationshipId;
            return this;
        }

        public Builder hardwareValidator(ImportHardwareValidator hardwareValidator) {
            this.hardwareValidator = hardwareValidator;
            return this;
        }

        public Builder lazilyCreateNodes() {
            return lazilyCreateNodes(true);
        }

        public Builder continuedImport() {
            return initialImport(false);
        }

        public CustomizationHooks build() {
            return new CustomizationHooks(this);
        }

        private Builder initialImport(boolean initialImport) {
            this.isInitialImport = initialImport;
            return this;
        }

        private Builder lazilyCreateNodes(boolean lazilyCreateNodes) {
            this.lazilyCreateNodes = lazilyCreateNodes;
            return this;
        }
    }
}
