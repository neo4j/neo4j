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

import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.importer.parsers.ColumnParser;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * {@link CsvNodePropertyColumnReader} for {@link org.neo4j.batchimport.api.input.IdType#INTEGER} /
 * {@link org.neo4j.batchimport.api.input.IdType#ACTUAL} ids.
 */
final class IntegerIdCsvNodePropertyColumnReader extends CsvNodePropertyColumnReader {

    IntegerIdCsvNodePropertyColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Map<Set<String>, List<FileGroup>> nodeFileGroupByAdditionalLabels,
            Configuration csvConfig,
            CollectorFactory collectorFactory) {
        super(fs, encoding, headersByPath, nodeFileGroupByAdditionalLabels, csvConfig, collectorFactory);
    }

    @Override
    ColumnParser idColumnParser(Header.Entry entry) {
        return ColumnParsers.integerIdColumn(csvConfig);
    }

    @Override
    IdColumnsParser createIdParser(
            NodeIdColumns nodeIdColumns, Header.Entry[] headerEntries, IdColumnsParser.IdSink sink) {
        return new IdColumnsParser.IntegerIdColumnsParser(nodeIdColumns, csvConfig, sink);
    }
}
