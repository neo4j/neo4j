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
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.ValidatedHeaders;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * First step of the resumable import logic. Validates CSV headers and estimates import size by sampling input files.
 * An instance of this class is expected to be used only once. After instantiating, call {@link #validateAndEstimate()}
 * to validate and get the resulting {@link ValidatedHeadersAndEstimates}.
 */
public class ValidateAndEstimateStep {

    private final Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels;
    private final Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType;
    private final CsvHeaderExtractor headerExtractor;
    private final ImportEstimator estimator;

    public ValidateAndEstimateStep(
            FileSystemAbstraction fileSystem,
            Configuration importConfiguration,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
            CsvHeaderExtractor headerExtractor) {
        this.nodeFileGroupsByAdditionalLabels = nodeFileGroupsByAdditionalLabels;
        this.relationshipFileGroupsByDefaultType = relationshipFileGroupsByDefaultType;
        this.headerExtractor = headerExtractor;
        this.estimator = new ImportEstimator(
                fileSystem, importConfiguration.maxNumberOfWorkerThreads(), encoding, headerExtractor.samplingConfig());
    }

    /** The result of {@link #validateAndEstimate}: the validated headers and the import size estimates. */
    public record ValidatedHeadersAndEstimates(ValidatedHeaders validatedHeaders, Estimates estimates) {
        public Map<Path, Header> headersByPath() {
            return validatedHeaders.headersByPath();
        }
    }

    public ValidatedHeadersAndEstimates validateAndEstimate() throws IOException {
        ValidatedHeaders validatedHeaders = headerExtractor.extractHeadersAndValidate();
        Estimates estimates = estimator.estimate(
                validatedHeaders, nodeFileGroupsByAdditionalLabels, relationshipFileGroupsByDefaultType);
        return new ValidatedHeadersAndEstimates(validatedHeaders, estimates);
    }
}
