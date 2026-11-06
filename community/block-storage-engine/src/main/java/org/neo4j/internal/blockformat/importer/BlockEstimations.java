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

import static org.neo4j.internal.blockformat.importer.BlockBatchImportSteps.currentMachine;
import static org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.assertResolvedSchemaCommands;
import static org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.flattenAnyPotentialGraphTypeConstraints;
import static org.neo4j.io.ByteUnit.bytesToString;

import java.io.IOException;
import java.io.PrintStream;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import org.neo4j.batchimport.api.BatchImporter.HardwareValidation;
import org.neo4j.batchimport.api.ImportHardwareValidator;
import org.neo4j.batchimport.api.ImportValidationException;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.internal.blockformat.estimation.HardwareKNN;
import org.neo4j.internal.blockformat.estimation.HardwareTier;
import org.neo4j.internal.blockformat.estimation.MachineSpec;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand;
import org.neo4j.util.FeatureToggles;

/**
 * Utility for predicting and displaying hardware requirements based on an {@link Input}'s {@link Estimates} content.
 */
public interface BlockEstimations {

    boolean SHOW_RAM_CPU_ESTIMATES = FeatureToggles.flag(BlockEstimations.class, "showRAMAndCPUEstimations", false);

    /**
     * Scaling factor to use on import hardware to allow for the temp storage used during relationship imports.
     */
    double PEAK_STORAGE_SCALING = 1.5;

    /**
     * Calculate and display the {@link Estimates} for a given batch {@link Input}
     * @param schemaCommands the schema object to be created during the import
     * @param estimates the estimates for the import
     * @param output where to display the estimates
     */
    static void outputBatchEstimates(List<SchemaCommand> schemaCommands, Estimates estimates, PrintStream output) {
        outputEstimates(schemaCommands, estimates, false, output);
    }

    /**
     * Predicts the maximum hardware requirements based on the import estimations and the indexes/constraints that
     * would be created.
     * @param schemaCommands the schema object to be created during the import
     * @param estimates the estimates for the import
     * @return the predicted  machine specifications
     * @throws IOException if unable to perform the validation
     */
    static HardwareTier predictHardwareRecommendations(List<SchemaCommand> schemaCommands, Estimates estimates)
            throws IOException {
        try (var classifier = HardwareKNN.create()) {
            return classifier.predict(schemaCommands, estimates);
        }
    }

    /**
     * Predicts the machine requirements based on the import estimations and the indexes/constraints that would be
     * created.
     * @param schemaCommands the schema object to be created during the import
     * @param estimates the estimates for the import
     * @return the predicted  machine specifications
     * @throws IOException if unable to perform the validation
     */
    static MachineSpec predictMachineRecommendations(List<SchemaCommand> schemaCommands, Estimates estimates)
            throws IOException {
        return predictHardwareRecommendations(schemaCommands, estimates).toMachineSpec();
    }

    /**
     * @param hardwareValidation the level of validation to perform
     * @param output where to display the validation output
     * @return the (optional) validator
     */
    static Optional<MachineSpecValidator> machineSpecValidator(
            HardwareValidation hardwareValidation, PrintStream output) {
        return Optional.ofNullable(
                switch (hardwareValidation) {
                    case NONE -> null;
                    case INFORMATION -> reportingDiskUsageValidator(output, true);
                    case WARNING -> reportingDiskUsageValidator(output, false);
                    case STRICT -> strictDiskUsageValidator();
                });
    }
    /**
     * Scales the predicted machine spec to allow for temporary storage processing during an import
     * @param predictedSpec the predicted  machine specification
     * @return the scaled  machine specification
     */
    static MachineSpec expandToPeakStorageSize(MachineSpec predictedSpec) {
        return predictedSpec.withUpdatedStorage((long) (predictedSpec.diskSizeInBytes() * PEAK_STORAGE_SCALING));
    }

    /**
     * Calculate and display the {@link Estimates} for a given incremental {@link Input}
     * @param input the input to estimate
     * @param numberOfThreads the number of threads used to perform the estimation
     * @param output where to display the estimates
     * @throws IOException if unable to calculate the estimates
     */
    static void outputIncrementalEstimates(Input input, int numberOfThreads, PrintStream output) throws IOException {
        var estimates = input.validateAndEstimate(new BlockPropertySizeCalculator(), numberOfThreads);
        outputEstimates(
                flattenAnyPotentialGraphTypeConstraints(assertResolvedSchemaCommands(input.schemaCommandSource())),
                estimates,
                true,
                output);
    }

    static ImportHardwareValidator importHardwareValidator(MachineSpecValidator validator) {
        var currentSpec = currentMachine();
        return (schemaCommands, estimates) -> {
            try {
                validator.validate(currentSpec, predictMachineRecommendations(schemaCommands, estimates));
            } catch (IOException ex) {
                throw new ImportValidationException("Unable to perform the hardware prediction", ex);
            }
        };
    }

    /**
     * @return a {@link MachineSpecValidator} that reports details about the predicted import and warnings if the
     * provided spec is not sufficient for the predicted import size.
     */
    static MachineSpecValidator reportingDiskUsageValidator(PrintStream output, boolean withInfo) {
        return (importSpec, predictedSpec) -> {
            if (withInfo) {
                output.println("Estimated server sizing:");
                columnPrint(
                        output,
                        "Disk",
                        predictedSpec.diskSize(),
                        "CRITICAL REQUIREMENT - Must be met or import will fail");
                if (SHOW_RAM_CPU_ESTIMATES) {
                    columnPrint(
                            output,
                            "RAM",
                            predictedSpec.ram(),
                            "TARGET MAXIMUM - Scalable; can run with fewer resources");
                    columnPrint(
                            output,
                            "Cores",
                            String.valueOf(predictedSpec.cores()),
                            "TARGET MAXIMUM - Scalable; lower count will only increase execution time");
                }
                output.println();
            }

            var peakStorage = expandToPeakStorageSize(predictedSpec);
            if (importSpec.diskSizeInBytes() < peakStorage.diskSizeInBytes()) {
                output.printf("WARNING: " + storageWarning(importSpec.diskSize(), peakStorage.diskSize()));
                output.println(
                        "  NOTE the peak storage requirements are higher than the recommended specifications as some"
                                + " temporary data structures are required during the import process.");
                output.println();
            }
        };
    }

    /**
     * @return a {@link MachineSpecValidator} that throws an error if the provided spec is not sufficient for the
     * predicted import size.
     */
    static MachineSpecValidator strictDiskUsageValidator() {
        return (importSpec, predictedSpec) -> {
            var peakStorage = expandToPeakStorageSize(predictedSpec);
            if (importSpec.diskSizeInBytes() < peakStorage.diskSizeInBytes()) {
                throw new ImportValidationException(storageWarning(importSpec.diskSize(), peakStorage.diskSize()));
            }
        };
    }

    private static String storageWarning(String actualSize, String predictedSize) {
        return "This machine has %s of storage but the peak storage requirements for an import of this size could be as high as %s"
                .formatted(actualSize, predictedSize);
    }

    private static void columnPrint(PrintStream output, String type, String value, String description) {
        output.printf("    %-6s %-15s [%s]%n", type + ":", value, description);
    }

    private static void outputEstimates(
            List<SchemaCommand> schemaCommands,
            Estimates estimates,
            boolean includeUpdatesAndDeletes,
            PrintStream output) {
        if (!schemaCommands.isEmpty()) {
            output.println("Schema commands:");
            output.printf(
                    "  Indexes to be created: %d%n", count(schemaCommands, IndexCommand.Create.class::isInstance));
            if (includeUpdatesAndDeletes) {
                output.printf(
                        "  Indexes to be dropped: %d%n", count(schemaCommands, IndexCommand.Drop.class::isInstance));
            }
            output.printf(
                    "  Constraints to be created: %d%n",
                    count(schemaCommands, ConstraintCommand.Create.class::isInstance));
            if (includeUpdatesAndDeletes) {
                output.printf(
                        "  Constraints to be dropped: %d%n",
                        count(schemaCommands, ConstraintCommand.Drop.class::isInstance));
            }
            output.println();
        }

        output.println("Estimated entity counts / sizes:");
        output.printf("  Nodes: %d%n", estimates.numberOfNodes());
        if (includeUpdatesAndDeletes) {
            output.printf("    Includes updates: %s%n", estimates.containsNodeUpdates());
        }
        output.printf("    Labels: %d%n", estimates.numberOfNodeLabels());
        output.printf("    Total property count: %d%n", estimates.numberOfNodeProperties());
        output.printf("    Total properties size: %s%n", bytesToString(estimates.sizeOfNodeProperties()));
        output.printf("  Relationships: %d%n", estimates.numberOfRelationships());
        if (includeUpdatesAndDeletes) {
            output.printf("    Includes updates: %s%n", estimates.containsRelationshipUpdates());
        }
        output.printf("    Total property count: %d%n", estimates.numberOfRelationshipProperties());
        output.printf("    Total properties size: %s%n", bytesToString(estimates.sizeOfRelationshipProperties()));
        output.println();
    }

    private static long count(List<SchemaCommand> commands, Predicate<SchemaCommand> filter) {
        return commands.stream().filter(filter).count();
    }

    @FunctionalInterface
    interface MachineSpecValidator {
        void validate(MachineSpec actualSpec, MachineSpec predictedSpec) throws ImportValidationException;
    }
}
