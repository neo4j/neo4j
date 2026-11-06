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

import static org.neo4j.internal.helpers.Exceptions.throwIfInstanceOfOrUnchecked;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.ValidatedHeaders;
import org.neo4j.internal.blockformat.importer.AbstractCsvColumnReader.SampledBytes;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * Stateless sampler that turns validated CSV headers plus file groups into {@link Estimates}, by sampling
 * every file in parallel and extrapolating each sample up to its full file size.
 */
final class ImportEstimator {

    private final FileSystemAbstraction fileSystem;
    private final int numberOfWorkerThreads;
    private final Charset encoding;
    private final Configuration config;

    ImportEstimator(
            FileSystemAbstraction fileSystem, int numberOfWorkerThreads, Charset encoding, Configuration config) {
        this.fileSystem = fileSystem;
        this.numberOfWorkerThreads = numberOfWorkerThreads;
        this.encoding = encoding;
        this.config = config;
    }

    Estimates estimate(
            ValidatedHeaders validatedHeaders,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType)
            throws IOException {
        Map<Path, Header> nodeHeaders = validatedHeaders.nodeHeaders();
        Map<Path, Header> relationshipHeaders = validatedHeaders.relationshipHeaders();
        IdType idType = validatedHeaders.idType();
        boolean delimitIds = validatedHeaders.delimitIds();

        List<Future<Sample>> nodeSamplings;
        List<Future<Sample>> relationshipSamplings;
        try (ExecutorService executor = Executors.newFixedThreadPool(numberOfWorkerThreads)) {
            nodeSamplings = sample(
                    nodeFileGroupsByAdditionalLabels.values(),
                    executor,
                    (file, firstLineIsHeader) -> sampleNode(
                            file,
                            nodeHeaders,
                            firstLineIsHeader,
                            idType,
                            delimitIds,
                            nodeFileGroupsByAdditionalLabels));
            relationshipSamplings = sample(
                    relationshipFileGroupsByDefaultType.values(),
                    executor,
                    (file, firstLineIsHeader) -> sampleRel(
                            file,
                            relationshipHeaders,
                            firstLineIsHeader,
                            idType,
                            delimitIds,
                            relationshipFileGroupsByDefaultType));
        }

        var nodeSample = combineSamples(nodeSamplings);
        var relationshipSample = combineSamples(relationshipSamplings);

        // Resumable import is full-import only, so the containsUpdates flags are always false
        long propPreAllocAdditional = CsvHeaderExtractor.propertyPreAllocateRounding(
                        nodeSample.propertySize() + relationshipSample.propertySize())
                / 2;
        return Estimates.knownEstimates(
                nodeSample.entityCount(),
                relationshipSample.entityCount(),
                nodeSample.propertyCount(),
                relationshipSample.propertyCount(),
                nodeSample.propertySize() + propPreAllocAdditional,
                relationshipSample.propertySize() + propPreAllocAdditional,
                nodeSample.labelCount(),
                false,
                false);
    }

    /**
     * Scales a sample up to the full file, assuming the sampled rows are representative
     * (mirrors the CSV input's sampling extrapolation).
     */
    private Sample extrapolate(Sample sample, SampledBytes sampled, Path file) throws IOException {
        if (sample.entityCount() == 0) {
            return sample;
        }
        double ratio = CsvHeaderExtractor.extrapolationRatio(decompressedSize(sampled, file), sampled.bytesRead());
        return new Sample(
                (long) (sample.entityCount() * ratio),
                (long) (sample.propertyCount() * ratio),
                (long) (sample.propertySize() * ratio),
                (long) (sample.labelCount() * ratio));
    }

    /**
     * The sampled byte position is in decompressed bytes, so the extrapolation basis must be the decompressed file
     * size. A compressed source that was not produced in full does not know that size yet; its on-disk size is
     * scaled by the observed compression ratio instead.
     */
    private long decompressedSize(SampledBytes sampled, Path file) throws IOException {
        if (sampled.sourceSize() >= 0) {
            return sampled.sourceSize();
        }
        return (long) (fileSystem.getFileSize(file) / sampled.compressionRatio());
    }

    @FunctionalInterface
    private interface SamplingTask {
        Sample sample(FileGroup.NumberedFile file, boolean firstLineIsHeader) throws IOException;
    }

    /**
     * Submits one sampling task per file of every file group; the first file of each group is read with
     * {@code firstLineIsHeader = true}.
     */
    private static List<Future<Sample>> sample(
            Collection<List<FileGroup>> fileGroups, ExecutorService executor, SamplingTask task) {
        List<Future<Sample>> samplings = new ArrayList<>();
        for (List<FileGroup> groups : fileGroups) {
            for (FileGroup fileGroup : groups) {
                boolean firstLineIsHeader = true;
                for (FileGroup.NumberedFile file : fileGroup.files()) {
                    boolean finalFirstLineIsHeader = firstLineIsHeader;
                    samplings.add(executor.submit(() -> task.sample(file, finalFirstLineIsHeader)));
                    firstLineIsHeader = false;
                }
            }
        }
        return samplings;
    }

    private static Sample getSample(Future<Sample> x) throws IOException {
        try {
            return x.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            // Rethrow IOException and unchecked exceptions (incl. Error) as-is; wrap only checked causes.
            throwIfInstanceOfOrUnchecked(e.getCause(), IOException.class, RuntimeException::new);
            throw new RuntimeException(e.getCause());
        }
    }

    private static Sample combineSamples(List<Future<Sample>> samplings) throws IOException {
        Sample combined = Sample.empty();
        for (Future<Sample> sampling : samplings) {
            combined = combined.plus(getSample(sampling));
        }
        return combined;
    }

    private Sample sampleNode(
            FileGroup.NumberedFile file,
            Map<Path, Header> nodeHeaders,
            boolean firstLineIsHeader,
            IdType idType,
            boolean delimitIds,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels)
            throws IOException {
        return sampleFile(
                file,
                firstLineIsHeader,
                CsvNodePropertyColumnReader.create(
                        fileSystem,
                        delimitIds,
                        encoding,
                        nodeHeaders,
                        nodeFileGroupsByAdditionalLabels,
                        config,
                        idType,
                        Collector.EMPTY,
                        CollectorScope.ANY),
                NodeSamplingVisitor::new);
    }

    private Sample sampleRel(
            FileGroup.NumberedFile file,
            Map<Path, Header> relationshipHeaders,
            boolean firstLineIsHeader,
            IdType idType,
            boolean delimitIds,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType)
            throws IOException {
        return sampleFile(
                file,
                firstLineIsHeader,
                CsvRelationshipPropertyColumnReader.create(
                        fileSystem,
                        delimitIds,
                        encoding,
                        relationshipHeaders,
                        config,
                        idType,
                        Collector.EMPTY,
                        relationshipFileGroupsByDefaultType),
                RelationshipSamplingVisitor::new);
    }

    private <V extends SamplingVisitor> Sample sampleFile(
            FileGroup.NumberedFile file,
            boolean firstLineIsHeader,
            AbstractCsvPropertyColumnReader<? super V, ?> reader,
            Function<BlockPropertySizeCalculator, V> visitorFactory)
            throws IOException {
        // Each task gets its own calculator: BlockPropertySizeCalculator holds mutable estimator buffers and is not
        // safe to share across the parallel sampling tasks.
        var visitor = visitorFactory.apply(new BlockPropertySizeCalculator());
        SampledBytes sampled = reader.sampleFile(file, visitor, firstLineIsHeader);
        return extrapolate(visitor.sample(), sampled, file.path());
    }
}
