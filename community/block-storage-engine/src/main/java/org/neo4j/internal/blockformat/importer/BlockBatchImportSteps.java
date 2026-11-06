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

import java.io.Closeable;
import java.io.IOException;
import java.util.Set;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.internal.blockformat.estimation.MachineSpec;
import org.neo4j.io.ByteUnit;
import oshi.SystemInfo;
import oshi.hardware.HWDiskStore;

/**
 * There are a number of steps involved in importing data. This interface makes those steps explicit
 * and has a default method to run them all (except {@link #initialize(Input, CustomizationHooks)}.
 * This is useful since there are a number of places doing this, like full, incremental and spd import.
 */
public interface BlockBatchImportSteps extends Closeable {
    void initialize(Input input, CustomizationHooks customizationHooks) throws IOException;

    void importSchema() throws IOException;

    void importNodes() throws IOException;

    void prepareRelationshipImport() throws IOException;

    void importRelationships() throws IOException;

    void postProcessing(Set<PostProcessingTask> tasks) throws IOException;

    default void runAllImportSteps() throws IOException {
        importSchema();
        importNodes();
        prepareRelationshipImport();
        importRelationships();
        postProcessing(PostProcessingTask.all());
    }

    enum PostProcessingTask {
        prepare,
        flush_page_cache,
        checkpoint;

        public static Set<PostProcessingTask> all() {
            return Set.of(values());
        }
    }

    /**
     * @return the hardware specifications for the current machine.
     */
    static MachineSpec currentMachine() {
        var systemInfo = new SystemInfo();
        var processors =
                systemInfo.getHardware().getProcessor().getLogicalProcessors().size();
        var hardwareLayer = systemInfo.getHardware();
        var machineRAMGb =
                (int) ByteUnit.Byte.toGibiBytes(hardwareLayer.getMemory().getTotal());
        var maxDiskSize = hardwareLayer.getDiskStores().stream()
                .mapToLong(HWDiskStore::getSize)
                .max()
                .orElse(0L);
        return new MachineSpec(machineRAMGb, processors, maxDiskSize);
    }
}
