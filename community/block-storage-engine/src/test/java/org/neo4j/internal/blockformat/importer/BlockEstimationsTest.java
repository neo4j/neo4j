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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.ByteUnit.gibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.ImportValidationException;
import org.neo4j.internal.blockformat.estimation.HardwareTier;
import org.neo4j.internal.blockformat.estimation.MachineSpec;

class BlockEstimationsTest {
    @ParameterizedTest
    @MethodSource("machineSpecValidation")
    void reportingMachineSpecValidationWithInfo(MachineSpec importSpec, MachineSpec machineSpec, String errorMessage)
            throws IOException {
        try (var out = new ByteArrayOutputStream()) {
            BlockEstimations.reportingDiskUsageValidator(new PrintStream(out), true)
                    .validate(importSpec, machineSpec);

            var output = out.toString(StandardCharsets.UTF_8);
            assertThat(output).contains("Estimated server sizing");
            if (errorMessage == null) {
                assertThat(output).doesNotContain("WARNING");
            } else {
                assertThat(output).contains("WARNING").contains(errorMessage);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("machineSpecValidation")
    void reportingMachineSpecValidationWithWarnings(
            MachineSpec importSpec, MachineSpec machineSpec, String errorMessage) throws IOException {
        try (var out = new ByteArrayOutputStream()) {
            BlockEstimations.reportingDiskUsageValidator(new PrintStream(out), false)
                    .validate(importSpec, machineSpec);

            var output = out.toString(StandardCharsets.UTF_8);
            assertThat(output).doesNotContain("Estimated server sizing");
            if (errorMessage == null) {
                assertThat(output).doesNotContain("WARNING");
            } else {
                assertThat(output).contains("WARNING").contains(errorMessage);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("machineSpecValidation")
    void strictMachineSpecValidation(MachineSpec importSpec, MachineSpec machineSpec, String errorMessage) {
        var validator = BlockEstimations.strictDiskUsageValidator();
        if (errorMessage == null) {
            assertThatNoException().isThrownBy(() -> validator.validate(importSpec, machineSpec));
        } else {
            assertThatThrownBy(() -> validator.validate(importSpec, machineSpec))
                    .isInstanceOf(ImportValidationException.class)
                    .hasMessageContaining(errorMessage);
        }
    }

    private static Stream<Arguments> machineSpecValidation() {
        return Stream.of(
                arguments(HardwareTier.GB1, gibiBytes(1), error("1.000GiB", "1.500GiB")),
                arguments(HardwareTier.GB1, gibiBytes(2), null),
                arguments(HardwareTier.GB2, gibiBytes(2), error("2.000GiB", "3.000GiB")),
                arguments(HardwareTier.GB2, gibiBytes(3) - mebiBytes(256), error("2.750GiB", "3.000GiB")),
                arguments(HardwareTier.GB2, gibiBytes(3), null),
                arguments(HardwareTier.GB64, gibiBytes(95), error("95.00GiB", "96.00GiB")),
                arguments(HardwareTier.GB64, gibiBytes(96), null));
    }

    private static Arguments arguments(HardwareTier hardware, long newDiskSize, String errorMessage) {
        var spec = hardware.toMachineSpec();
        return Arguments.of(spec.withUpdatedStorage(newDiskSize), spec, errorMessage);
    }

    private static String error(String actual, String expectedSize) {
        return "This machine has %s of storage but the peak storage requirements for an import of this size could be as high as %s"
                .formatted(actual, expectedSize);
    }
}
