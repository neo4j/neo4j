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
import java.util.Map;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.importer.parsers.StringParser;
import org.neo4j.io.fs.FileSystemAbstraction;

/** {@link CsvNodeIdColumnReader} for {@link org.neo4j.batchimport.api.input.IdType#STRING} ids. */
final class StringIdCsvIdColumnReader extends CsvNodeIdColumnReader {
    private final boolean delimitIds;
    private final StringParser stringParser;

    StringIdCsvIdColumnReader(
            FileSystemAbstraction fs,
            boolean delimitIds,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            Collector badCollector,
            long rangeSize) {
        super(fs, encoding, headersByPath, csvConfig, badCollector, rangeSize);
        this.delimitIds = delimitIds;
        this.stringParser = new StringParser(csvConfig, chunkSize);
    }

    @Override
    IdColumnsParser createIdParser(
            NodeIdColumns nodeIdColumns, Header.Entry[] headerEntries, IdColumnsParser.IdSink sink) {
        return new IdColumnsParser.StringIdColumnsParser(
                delimitIds, nodeIdColumns, headerEntries, stringParser, csvConfig, sink);
    }
}
