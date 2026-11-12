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
package org.neo4j.importer;

import static java.lang.Math.toIntExact;
import static java.util.stream.Collectors.toSet;
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.csv.reader.Configuration.COMMAS;
import static org.neo4j.importer.ImportConverters.parseFilesList;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_ID;
import static picocli.CommandLine.Command;
import static picocli.CommandLine.Help.Visibility.ALWAYS;
import static picocli.CommandLine.Help.Visibility.NEVER;

import java.io.Closeable;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.neo4j.batchimport.api.BatchImporter.HardwareValidation;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.IndexConfig;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.cli.AbstractAdminCommand;
import org.neo4j.cli.AdminTool;
import org.neo4j.cli.CommandFailedException;
import org.neo4j.cli.Converters.ByteUnitConverter;
import org.neo4j.cli.Converters.DatabaseNameConverter;
import org.neo4j.cli.Converters.MaxOffHeapMemoryConverter;
import org.neo4j.cli.ExecutionContext;
import org.neo4j.cli.ExitCode;
import org.neo4j.cloud.storage.SchemeFileSystemAbstraction;
import org.neo4j.cloud.storage.StorageUtils;
import org.neo4j.commandline.dbms.CannotWriteException;
import org.neo4j.commandline.dbms.LockChecker;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.cypher.internal.config.CypherConfiguration;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.importer.FileImporter.FileInputType;
import org.neo4j.importer.ImportConverters.EscapedCharacterConverter;
import org.neo4j.importer.ImportConverters.FileInputTypeConverter;
import org.neo4j.importer.ImportConverters.IdTypeConverter;
import org.neo4j.importer.ImportConverters.NodeFilesConverter;
import org.neo4j.importer.ImportConverters.NodeFilesGroup;
import org.neo4j.importer.ImportConverters.RelationshipFilesConverter;
import org.neo4j.importer.ImportConverters.RelationshipFilesGroup;
import org.neo4j.importer.SchemaCommandReader.ReaderConfig;
import org.neo4j.importer.SchemaCommandSource.DeferredSchemaCommands;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.DefaultAdditionalIds;
import org.neo4j.internal.batchimport.input.BadCollector;
import org.neo4j.internal.schema.SchemaCommand.SchemaCommandReaderException;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction.PatternStyle;
import org.neo4j.io.fs.FileSystemUtils;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.context.FixedVersionContextSupplier;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.api.exceptions.ConsoleFriendlyException;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.kernel.database.NormalizedDatabaseName;
import org.neo4j.kernel.impl.index.schema.IndexImporterFactoryImpl;
import org.neo4j.kernel.impl.util.Validators.DirectoryListing;
import org.neo4j.kernel.internal.Version;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.internal.LogService;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.DeprecatedFormatWarning;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.token.TokenHolders;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.wal.files.LogTailMetadataFactoryImpl;
import org.neo4j.wal.files.TransactionLogInitializer;
import picocli.CommandLine;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;

@Command(
        name = "import",
        description = "High-speed import of data from CSV files, optimized for fault-free data.",
        subcommands = {ImportCommand.Full.class, CommandLine.HelpCommand.class})
@SuppressWarnings("FieldMayBeFinal")
public class ImportCommand {
    /**
     * Arguments and logic shared between Full and Incremental import commands.
     */
    public abstract static class Base extends AbstractAdminCommand {
        public static final org.neo4j.csv.reader.Configuration DEFAULT_CSV_CONFIG = COMMAS;
        private static final Configuration DEFAULT_IMPORTER_CONFIG = DEFAULT;

        private static final String RESUME_OPTION = "--resume";
        protected static final String SKIP_BAD_RELATIONSHIPS_OPTION = "--skip-bad-relationships";
        protected static final String SKIP_DUPLICATE_NODES_OPTION = "--skip-duplicate-nodes";

        private static final Set<String> BLOCK_FORMATS = Set.of("block", "multiversion_block");

        /**
         * Options that may be passed alongside {@value #RESUME_OPTION}, overriding what the attempt being resumed
         * used. Everything else is taken from that attempt, see {@link #rerunFromPreviousAttempt()}.
         */
        private static final Set<String> OPTIONS_ALLOWED_WITH_RESUME =
                Set.of(SKIP_BAD_RELATIONSHIPS_OPTION, SKIP_DUPLICATE_NODES_OPTION);

        enum OnOffAuto {
            ON,
            OFF,
            AUTO
        }

        static class OnOffAutoConverter implements ITypeConverter<OnOffAuto> {
            @Override
            public OnOffAuto convert(String value) throws Exception {
                return OnOffAuto.valueOf(value.toUpperCase(Locale.ROOT));
            }
        }

        static class PatternStyleConverter implements ITypeConverter<PatternStyle> {
            @Override
            public PatternStyle convert(String value) throws Exception {
                return PatternStyle.valueOf(value.toUpperCase(Locale.ROOT));
            }
        }

        enum MultilineFormat {
            /**
             * Format for the legacy multiline parsing in single threaded mode
             */
            V1,
            /**
             * Format for the new, reverse scan of multiline CSV documents. This has the restriction that at least one
             * text field MUST be quoted per row.
             */
            V2
        }

        static class MultilineFormatConverter implements ITypeConverter<MultilineFormat> {
            @Override
            public MultilineFormat convert(String value) throws Exception {
                return MultilineFormat.valueOf(value.toUpperCase(Locale.ROOT));
            }
        }

        @Option(
                names = "--dry-run",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Flag used to indicate that a dry run of the import should be performed, i.e. no data "
                        + "will actually be imported, only the validation of the various arguments and estimation of "
                        + "size of the import will be performed and reported.")
        private boolean dryRun;

        @Option(
                names = "--legacy",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Zzzing",
                hidden = true)
        private boolean legacy = true;

        @Option(
                names = RESUME_OPTION,
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Resume the last import. Reruns it with the arguments it was invoked with, so it can "
                        + "only be combined with the options that are allowed to override those.",
                hidden = true)
        private boolean resume;

        @Option(
                names = "--resumable-import-checkpoint-interval",
                showDefaultValue = ALWAYS,
                paramLabel = "<duration>",
                description = "How often to write resumable import checkpoints.",
                hidden = true)
        private Duration resumableImportCheckpointInterval = Duration.ofHours(1);

        @Option(
                names = "--schema",
                paramLabel = "<path>",
                description =
                        "Path to the file containing the Cypher commands for creating indexes and constraints during"
                                + " data import.\n"
                                + "It is possible to load commands from AWS S3 buckets, Google Cloud storage buckets, and"
                                + " Azure buckets using the appropriate URI as the path.")
        private String schemaCommands;

        @Parameters(
                index = "0",
                converter = DatabaseNameConverter.class,
                defaultValue = DEFAULT_DATABASE_NAME,
                description = "Name of the database to import.%n"
                        + "  If the database into which you import does not exist prior to importing,%n"
                        + "  you must create it subsequently using CREATE DATABASE.")
        private NormalizedDatabaseName database;

        @Option(
                names = "--report-file",
                paramLabel = "<path>",
                description = "File in which to store the report of the csv-import.")
        private Path reportFile;

        @Option(
                names = "--id-type",
                paramLabel = "string|integer|actual",
                defaultValue = "string",
                description = "Each node must provide a unique ID. This is used to find the "
                        + "correct nodes when creating relationships. Possible values are:%n"
                        + "  string: arbitrary strings for identifying nodes,%n"
                        + "  integer: arbitrary integer values for identifying nodes,%n"
                        + "  actual: (advanced) actual node IDs.%n"
                        + "For more information on ID handling, please see the Neo4j Manual: "
                        + "https://neo4j.com/docs/operations-manual/current/tools/import/",
                converter = IdTypeConverter.class)
        IdType defaultIdType = IdType.STRING;

        @Option(
                names = "--input-encoding",
                paramLabel = "<character-set>",
                description = "Character set that input data is encoded in.")
        private Charset inputEncoding = StandardCharsets.UTF_8;

        @Option(
                names = "--ignore-extra-columns",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "If unspecified columns should be ignored during the import.")
        private boolean ignoreExtraColumns;

        @Option(
                names = "--path-pattern-style",
                showDefaultValue = ALWAYS,
                paramLabel = "regex|glob|none",
                converter = PatternStyleConverter.class,
                defaultValue = "regex",
                description = "Pattern style to use for matching --nodes and --relationships files.")
        private PatternStyle patternStyle;

        private static final String MULTILINE_FIELDS = "--multiline-fields";
        private static final String MULTILINE_FIELDS_FORMAT = MULTILINE_FIELDS + "-format";

        @ArgGroup(exclusive = false)
        private MultilineFieldOptions multilineFieldOptions;

        static class MultilineFieldOptions {
            @Option(
                    names = MULTILINE_FIELDS,
                    required = true,
                    paramLabel = "true|false|<path>[,<path>]",
                    fallbackValue = "true",
                    description =
                            "In v1, whether or not fields from an input source can span multiple lines, i.e. contain "
                                    + "newline characters. Setting " + MULTILINE_FIELDS
                                    + "=true can severely degrade the performance of the importer. Therefore, use it"
                                    + " with care, especially with large imports. In v2, this option will specify the"
                                    + " list of files that contain multiline fields. Files can also be specified using"
                                    + " regular expressions.")
            private String multilineFields;

            @Option(
                    names = MULTILINE_FIELDS_FORMAT,
                    converter = MultilineFormatConverter.class,
                    showDefaultValue = ALWAYS,
                    defaultValue = "v1",
                    paramLabel = "v1|v2",
                    description = "Controls the parsing of input source that can span multiple lines, i.e. contain "
                            + "newline characters. When set to v1, the value for " + MULTILINE_FIELDS + " can only be "
                            + "true or false. When set to v2, the value for " + MULTILINE_FIELDS
                            + " should be the list of files that contain multiline fields.")
            private MultilineFormat multilineFormat = MultilineFormat.V1;
        }

        @Option(
                names = "--ignore-empty-strings",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description =
                        "Whether or not empty string fields, i.e. \"\" from input source are ignored, i.e. treated as"
                                + " null.")
        private boolean ignoreEmptyStrings = DEFAULT_CSV_CONFIG.emptyQuotedStringsAsNull();

        @Option(
                names = "--trim-strings",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Whether or not strings should be trimmed for whitespaces.")
        private boolean trimStrings = DEFAULT_CSV_CONFIG.trimStrings();

        @Option(
                names = "--legacy-style-quoting",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Whether or not a backslash-escaped quote e.g. \\\" is interpreted as an inner quote.")
        private boolean legacyStyleQuoting = DEFAULT_CSV_CONFIG.legacyStyleQuoting();

        public static final String DELIMITER_WARNING_CSV =
                "For CSV data, this value must be different from the one specified in the `--delimiter` option.";

        @Option(
                names = "--delimiter",
                paramLabel = "<char>",
                converter = EscapedCharacterConverter.class,
                description = "Delimiter character between values in CSV data. "
                        + "Also accepts 'TAB' and e.g. 'U+002A' for specifying a character using Unicode. Note that "
                        + "the delimiter character must be a single byte character in UTF-8.")
        private char delimiter = DEFAULT_CSV_CONFIG.delimiter();

        @Option(
                names = "--accept-multibyte-delimiter",
                hidden = true,
                arity = "0..1",
                fallbackValue = "true",
                description = "Allow multibyte delimiter character, this will have performance impact and this option"
                        + " is only here to allow legacy delimiter characters")
        private boolean allowMultibyteDelimiter = false;

        @Option(
                names = "--array-delimiter",
                paramLabel = "<char>",
                converter = EscapedCharacterConverter.class,
                description = "Delimiter character between array elements within a value in CSV data. "
                        + "Also accepts 'TAB' and e.g. 'U+20AC' for specifying a character using Unicode. "
                        + DELIMITER_WARNING_CSV
                        + " For Parquet data, this is only needed if the array is encoded as a string.")
        private char arrayDelimiter = DEFAULT_CSV_CONFIG.arrayDelimiter();

        @Option(
                names = "--vector-delimiter",
                paramLabel = "<char>",
                converter = EscapedCharacterConverter.class,
                description = "Delimiter character between vector coordinates within a value in CSV data. "
                        + "Also accepts 'TAB' and e.g. 'U+20AC' for specifying a character using Unicode. "
                        + DELIMITER_WARNING_CSV
                        + " For Parquet data, this is only needed if the vector is encoded as a string.")
        private char vectorDelimiter = DEFAULT_CSV_CONFIG.vectorDelimiter();

        @Option(
                names = "--quote",
                paramLabel = "<char>",
                converter = EscapedCharacterConverter.class,
                description =
                        "Character to treat as a quotation mark for values in CSV data. For example, quotes can be escaped as per RFC 4180 by doubling them. "
                                + "Thus \"\" would be interpreted as a literal \". You cannot escape using \\. "
                                + DELIMITER_WARNING_CSV)
        private char quote = DEFAULT_CSV_CONFIG.quotationCharacter();

        @Option(
                names = "--read-buffer-size",
                paramLabel = "<size>",
                converter = ByteUnitConverter.class,
                description = "Size of each buffer for reading input data. "
                        + "It has to be at least large enough to hold the biggest single value in the input data. "
                        + "The value can be a plain number or a byte units string, e.g. 128k, 1m.")
        private long bufferSize = DEFAULT_CSV_CONFIG.bufferSize();

        @Option(
                names = "--max-off-heap-memory",
                paramLabel = "<size>",
                defaultValue = "90%",
                converter = MaxOffHeapMemoryConverter.class,
                description = MaxOffHeapMemoryConverter.DESCRIPTION)
        private long maxOffHeapMemory;

        @Option(
                names = "--high-parallel-io",
                showDefaultValue = ALWAYS,
                paramLabel = "on|off|auto",
                defaultValue = "auto",
                converter = OnOffAutoConverter.class,
                description =
                        "Ignore environment-based heuristics and indicate if the target storage subsystem can support"
                                + " parallel IO with high throughput or auto detect.  Typically this is on for SSDs, large"
                                + " raid arrays, and network-attached storage.")
        private OnOffAuto highIo;

        private static final String THREADS = "--threads";

        @Option(
                names = THREADS,
                paramLabel = "<num>",
                description = "(advanced) Max number of worker threads used by the importer. Defaults to the number of"
                        + " available processors reported by the JVM. There is a certain amount of minimum threads"
                        + " needed so for that reason there is no lower bound for this value. For optimal"
                        + " performance, this value should not be greater than the number of available"
                        + " processors.")
        private int threads = DEFAULT_IMPORTER_CONFIG.maxNumberOfWorkerThreads();

        protected static final String BAD_TOLERANCE_OPTION = "--bad-tolerance";

        @Option(
                names = BAD_TOLERANCE_OPTION,
                paramLabel = "<num>",
                description = "Number of bad entries before the import is aborted. The import process is optimized for"
                        + " error-free data. Therefore, cleaning the data before importing it is highly"
                        + " recommended. If you encounter any bad entries during the import process, you can set"
                        + " the number of bad entries to a specific value that suits your needs. However, setting"
                        + " a high value may affect the performance of the tool.")
        private long badTolerance = BadCollector.UNLIMITED_TOLERANCE;

        public static final String SKIP_BAD_ENTRIES_LOGGING = "--skip-bad-entries-logging";

        @Option(
                names = SKIP_BAD_ENTRIES_LOGGING,
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description =
                        "When set to `true`, the details of bad entries are not written in the log. Disabling logging"
                                + " can improve performance when the data contains lots of faults. Cleaning the data"
                                + " before importing it is highly recommended because faults dramatically affect the"
                                + " tool's performance even without logging.")
        private boolean skipBadEntriesLogging;

        @Option(
                names = SKIP_BAD_RELATIONSHIPS_OPTION,
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description =
                        "Whether or not to skip importing relationships that refer to missing node IDs, i.e. either"
                                + " start or end node ID/group referring to a node that was not specified by the node"
                                + " input data. Skipped relationships will be logged if they are within the limit of"
                                + " entities specified by " + BAD_TOLERANCE_OPTION + " and the "
                                + SKIP_BAD_ENTRIES_LOGGING
                                + " option is disabled.")
        boolean skipBadRelationships;

        @Option(
                names = "--strict",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                description =
                        "Whether or not the lookup of nodes referred to from relationships needs to be checked strict."
                                + " If disabled, most but not all relationships referring to non-existent nodes will be"
                                + " detected. If enabled all those relationships will be found but at the cost of lower"
                                + " performance.")
        private boolean strict = false;

        @Option(
                names = SKIP_DUPLICATE_NODES_OPTION,
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description =
                        "Whether or not to skip importing nodes that have the same ID/group. In the event of multiple"
                                + " nodes within the same group having the same ID, the first encountered will be"
                                + " imported, whereas consecutive such nodes will be skipped. Skipped nodes will be logged"
                                + " if they are within the limit of entities specified by " + BAD_TOLERANCE_OPTION
                                + " and the " + SKIP_BAD_ENTRIES_LOGGING + " option is disabled.")
        boolean skipDuplicateNodes;

        @Option(
                names = "--normalize-types",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "When `true`, non-array property values are converted to their equivalent Cypher types. "
                        + "For example, all integer values will be converted to 64-bit long integers.")
        private boolean normalizeTypes = true;

        @Option(
                names = "--nodes",
                arity = "1..*",
                converter = NodeFilesConverter.class,
                paramLabel = "[<label>[:<label>]...=]<files>",
                description = "Node CSV header and data. Multiple files will be logically seen as one big file from the"
                        + " perspective of the importer. The first line must contain the header. Multiple data"
                        + " sources like these can be specified in one import, where each data source has its own"
                        + " header. Files can also be specified using regular expressions.\n"
                        + "It is possible to import files from AWS S3 buckets, Google Cloud storage buckets, and"
                        + " Azure buckets using the appropriate URI as the path.")
        private List<NodeFilesGroup> nodes;

        @Option(
                names = "--relationships",
                arity = "1..*",
                converter = RelationshipFilesConverter.class,
                showDefaultValue = NEVER,
                paramLabel = "[<type>=]<files>",
                description =
                        "Relationship CSV header and data. Multiple files will be logically seen as one big file from"
                                + " the perspective of the importer. The first line must contain the header. Multiple data"
                                + " sources like these can be specified in one import, where each data source has its own"
                                + " header. Files can also be specified using regular expressions.\n"
                                + "It is possible to import files from AWS S3 buckets, Google Cloud storage buckets, and"
                                + " Azure buckets using the appropriate URI as the path.")
        private List<RelationshipFilesGroup> relationships = new ArrayList<>();

        @Option(
                names = "--auto-skip-subsequent-headers",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description =
                        "Automatically skip accidental header lines in subsequent files in file groups with more than"
                                + " one file.")
        private boolean autoSkipHeaders;

        @Option(
                names = "--ranges",
                hidden = true,
                defaultValue = "-1",
                description =
                        "(advanced) override the number of ranges the relationship data is split into during import."
                                + " Number of ranges relates to reducing unnecessary page faults during import and"
                                + " typically the number of ranges is automatically and optimally calculated for best"
                                + " performance. However, if it turns out that this calculation may not be optimal, this"
                                + " option can override this calculation")
        private int overrideNumRanges;

        @Option(
                names = "--input-type",
                paramLabel = "csv|parquet",
                description = "File type to import from. Can be csv or parquet. Defaults to csv.",
                converter = FileInputTypeConverter.class)
        FileImporter.FileInputType fileInputType;

        @Option(
                names = "--temp-path",
                paramLabel = "<path>",
                description =
                        "Provide a path where to store temporary files that are created and deleted during import. If"
                                + " not specifically provided, the default temp path will be created inside the database"
                                + " directory of the imported database.")
        private Path tempPath;

        @Option(
                names = "--disable-instrumentation",
                hidden = true,
                defaultValue = "false",
                fallbackValue = "true",
                description = "Disable import performance instrumentation.")
        private boolean disableInstrumentation;

        @Option(
                names = "--capture-java-flight-recordings",
                hidden = true,
                arity = "0..1",
                fallbackValue = "true",
                defaultValue = "true",
                description = "Enable import performance instrumentation to take java flight recordings when "
                        + "significant performance issues are found.")
        private boolean captureJFRs;

        @Option(
                names = "--capture-thread-dumps",
                hidden = true,
                arity = "0..1",
                fallbackValue = "true",
                defaultValue = "false",
                description = "Enable import performance instrumentation to take thread dumps when "
                        + "significant performance issues are found.")
        private boolean captureThreadDumps;

        @Option(
                names = "--profile",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                defaultValue = "false",
                description = "Capture a java flight recording for the entire duration of the import.")
        private boolean captureProfile;

        @Option(
                names = "--profile-results-path",
                paramLabel = "<path>",
                description = "Provide a path where to store java flight recordings captured with the --profile "
                        + "option. Requires --profile or --profile=true to be set to have an effect.")
        private Path captureProfileResultPath = null;

        protected Base(ExecutionContext ctx) {
            super(ctx);
        }

        @Override
        protected Optional<String> commandConfigName() {
            return Optional.of("database-import");
        }

        @FunctionalInterface
        protected interface MaybeLocker {
            Closeable maybeCheckLock(DatabaseLayout databaseLayout) throws CannotWriteException, IOException;
        }

        /**
         * (Optionally) decorates the import context monitor to receive callbacks about the various stages of the
         * import process.
         *
         * @param contextMonitor the import context monitor to decorate
         * @return the monitor to be used during the import process
         */
        public Monitor decorateImportContext(Monitor contextMonitor) {
            return contextMonitor;
        }

        @Override
        public void execute() throws Exception {
            Path previousContextDir = rerunFromPreviousAttempt();

            var format = importFormat();
            if (format != null && StorageEngineFactory.isFormatDeprecated(format)) {
                printf("WARNING: %s%n", DeprecatedFormatWarning.getTargetFormatWarning(format));
            }
            var parseResult = spec.commandLine().getParseResult();

            try (var importContext = ImportContext.create(
                    ctx.fs(),
                    database,
                    previousContextDir,
                    loadNeo4jConfig(format),
                    reportFile,
                    parseResult.expandedArgs(),
                    includeUpdatesInProgress(),
                    !disableInstrumentation && captureProfile && captureProfileResultPath == null,
                    verbose,
                    resumableImportCheckpointInterval)) {
                var databaseConfig = importContext.config();
                var resolvedDbFormat = databaseConfig.get(GraphDatabaseSettings.db_format);

                var databaseLayout = Neo4jLayout.of(databaseConfig).databaseLayout(database.name());
                try (var fileSystem = new SchemeFileSystemAbstraction(ctx.fs(), databaseConfig, importContext)) {
                    importConfigurationValidation(fileSystem, resolvedDbFormat, databaseConfig);

                    final var importerBuilder = configureFileImporterBuilder(FileImporter.builder()
                            .withCsvConfig(csvConfiguration(fileSystem))
                            .withImportConfig(importConfiguration(databaseConfig, importContext.baseDir()))
                            .withDatabaseLayout(databaseLayout)
                            .withDatabaseConfig(databaseConfig)
                            .withFileSystem(fileSystem)
                            .withStdOut(ctx.out())
                            .withStdErr(ctx.err())
                            .withDefaultIdType(defaultIdType)
                            .withDefaultIdTypeExplicit(parseResult.hasMatchedOption("--id-type"))
                            .withInputEncoding(inputEncoding)
                            .withIgnoreExtraColumns(ignoreExtraColumns)
                            .withBadTolerance(badTolerance)
                            .withSkipBadRelationships(skipBadRelationships)
                            .withSkipDuplicateNodes(skipDuplicateNodes)
                            .withSkipBadEntriesLogging(skipBadEntriesLogging)
                            .withSkipBadRelationships(skipBadRelationships)
                            .withNormalizeTypes(normalizeTypes)
                            .withVerbose(verbose)
                            .withAutoSkipHeaders(autoSkipHeaders)
                            .withSchemaCommands(parseSchemaCommands(fileSystem, databaseConfig))
                            .withReportChannel(importContext::collectorChannel)
                            .withLogProvider(importContext)
                            .withMonitor(decorateImportContext(importContext))
                            .withResumableStateAccessor(importContext));

                    FileImporter importer =
                            addInputData(fileSystem, importerBuilder).build();

                    validateInputType(importer.fileInputType());

                    boolean resumable = parseResult.hasMatchedOption("--legacy")
                            ? !legacy
                            : !useLegacyImporter(importer.fileInputType(), resolvedDbFormat);

                    if (dryRun) {
                        importer.dryRun(this, resumable);
                    } else {
                        try (var ignore = maybeLockChecker().maybeCheckLock(databaseLayout)) {
                            preImport(importContext, importer);
                            runImport(importer, importContext, resumable);
                            postImport(fileSystem, databaseConfig, importContext, databaseLayout);
                            importContext.markSuccessful();
                        }
                    }
                } catch (Exception e) {
                    throw importContext.captureError(e);
                }
            }
        }

        /**
         * Runs the import once the input is known and the database is locked. An edition with an importer of its own
         * overrides this to run that one instead of the batch importer.
         */
        protected void runImport(FileImporter importer, ImportContext importContext, boolean resumable)
                throws IOException {
            importer.doImport(this, resumable, resume);
        }

        private void preImport(ImportContext importContext, FileImporter importer) throws IOException {
            // Verify the input files before everything that writes, since a resume records its own input into the
            // context directory of the attempt it continues - persisting first would replace the record this reads
            // with a hash of the very input it is meant to reject
            ArrayList<Path> inputFiles = new ArrayList<>();
            collectFiles(importer.nodeFiles().values(), inputFiles);
            collectFiles(importer.relationshipFiles().values(), inputFiles);
            verifyInputFilesStillMatch(importContext, inputFiles);
            importContext.preamble(ctx.out());
            importContext.persistCliArgs();
            if (isResumable()) {
                // only a resumable import can be resumed, and only a resume has any use for the configuration
                importContext.persistConfig();

                importContext.persistInputFilesHash(inputFiles);
                importContext.persistNeo4jVersion(Version.getNeo4jVersion());
            }
        }

        /**
         * Refuses a resume whose input is no longer the input the attempt being resumed read. That attempt divided its
         * work over the input as it stood, and the state it left behind is indexed by where in those files it got to,
         * so continuing over different input would attribute what it already imported to data that was never there.
         */
        private void verifyInputFilesStillMatch(ImportContext importContext, ArrayList<Path> inputFiles)
                throws IOException {
            if (importContext.inputFilesChanged(inputFiles)) {
                throw new CommandFailedException(
                        "ERROR: the input files are no longer the ones the import attempt being resumed read - a file "
                                + "was added, removed, renamed or has a different size than it had then. Restore them "
                                + "to resume that attempt, or import again from the start over the input you have.");
            }
        }

        private static void collectFiles(Collection<? extends List<FileGroup>> fileGroups, List<Path> into) {
            for (List<FileGroup> groups : fileGroups) {
                for (FileGroup group : groups) {
                    for (NumberedFile file : group.files()) {
                        into.add(file.path());
                    }
                }
            }
        }

        /**
         * A resumed import takes its configuration from the attempt it resumes, so any option passed alongside
         * '--resume' that is not on {@link #OPTIONS_ALLOWED_WITH_RESUME} would be silently discarded and is
         * rejected instead. The database to resume may always be given, it identifies the attempt to pick up.
         */
        private void rejectOptionsNotAllowedWithResume() {
            List<String> rejected = matchedOptionNames()
                    .filter(name -> !name.equals(RESUME_OPTION))
                    .filter(name -> !OPTIONS_ALLOWED_WITH_RESUME.contains(name))
                    .toList();
            if (!rejected.isEmpty()) {
                throw new ParameterException(
                        spec.commandLine(),
                        "ERROR: '%s' reruns the previous import attempt with the arguments that attempt was invoked "
                                        .formatted(RESUME_OPTION)
                                + "with, so it can only be combined with %s. Remove: %s"
                                        .formatted(
                                                String.join(", ", new TreeSet<>(OPTIONS_ALLOWED_WITH_RESUME)),
                                                String.join(", ", rejected)));
            }
        }

        /**
         * The options on {@link #OPTIONS_ALLOWED_WITH_RESUME} matched by this invocation, rendered as arguments to
         * append to the resumed attempt's own arguments - appended last so they win over whatever that attempt used.
         */
        private List<String> optionOverridesForResume() {
            return spec.commandLine().getParseResult().matchedOptions().stream()
                    .filter(option -> OPTIONS_ALLOWED_WITH_RESUME.contains(option.longestName()))
                    .distinct()
                    .flatMap(option -> option.stringValues().stream().map(value -> option.longestName() + "=" + value))
                    .toList();
        }

        private Stream<String> matchedOptionNames() {
            return spec.commandLine().getParseResult().matchedOptions().stream()
                    .map(OptionSpec::longestName)
                    .distinct();
        }

        /**
         * '--resume' stands in for the whole invocation of the attempt it resumes: this command is populated a
         * second time, from that attempt's persisted CLI arguments, so that from here on it is indistinguishable
         * from having been invoked with them directly. That is also what gets persisted for this run, and thus what
         * a later '--resume' picks up in turn.
         *
         * @return the Path to the previous attempt's context directory, or {@code null} if '--resume' was not specified
         */
        Path rerunFromPreviousAttempt() throws IOException {
            if (!resume) {
                return null;
            }
            rejectOptionsNotAllowedWithResume();
            Path previousAttempt = previousAttemptContextDir();
            adoptInvocationOf(previousAttempt);
            verifyPreviousAttemptIsResumable(previousAttempt);
            validateVersionsMatching(previousAttempt);
            // only now does this command load its configuration the way the attempt being resumed asked for it
            verifyConfigStillMatches(previousAttempt);
            forceOverwriteDestinationForResume();
            return previousAttempt;
        }

        /**
         * The context directory of the attempt that '--resume' picks up, the most recent one for this database. An
         * import clears its context directory on completion unless it was retained, so nothing left behind for this
         * database means there is nothing to pick up either.
         */
        private Path previousAttemptContextDir() throws IOException {
            Path logsDir = loadNeo4jConfig(importFormat())
                    .get(GraphDatabaseSettings.logs_directory)
                    .toAbsolutePath();
            return ImportContext.mostRecentContextDir(ctx.fs(), logsDir, database.name())
                    .orElseThrow(
                            () -> new CommandFailedException("ERROR: nothing to resume found for database '%s' in '%s'."
                                    .formatted(database.name(), logsDir)));
        }

        /**
         * Populates this command from the CLI arguments the given attempt was invoked with, so that every option
         * holds what that attempt resolved it to rather than what this invocation of '--resume' left it at. The
         * options allowed alongside '--resume' are appended, overriding the attempt where they overlap.
         */
        private void adoptInvocationOf(Path contextDir) throws IOException {
            List<String> replayArgs = new ArrayList<>(
                    ImportContext.readCliArgs(ctx.fs(), contextDir).orElse(List.of()));
            // The overrides go last among the options. If they repeat an option the original attempt already used,
            // the later occurrence wins. Behind an end-of-options separator (`--`) they would parse as positionals,
            // so they go in ahead of it - and it keeps variadic options from consuming what follows it.
            int endOfOptions = replayArgs.indexOf("--");
            replayArgs.addAll(endOfOptions < 0 ? replayArgs.size() : endOfOptions, optionOverridesForResume());
            AdminTool.applyExecutionContext(new CommandLine(this), ctx)
                    .setOverwrittenOptionsAllowed(true)
                    .parseArgs(replayArgs.toArray(new String[0]));
        }

        /**
         * Refuses an attempt that cannot be continued: the resumable importer ('--legacy=false') is currently the
         * only importer that produces resumable state, and an attempt that completed has nothing left to resume -
         * rerunning it would overwrite
         * the database it produced. Reads what the attempt asked for off the fields {@link #adoptInvocationOf(Path)}
         * resolved its arguments into, rather than interpreting those arguments a second time here.
         */
        private void verifyPreviousAttemptIsResumable(Path contextDir) {
            if (!isResumable()) {
                throw new CommandFailedException(
                        "ERROR: '--resume' is only supported when the import attempt being resumed used "
                                + "'--legacy=false'.");
            }
            if (ImportContext.wasSuccessful(ctx.fs(), contextDir)) {
                throw new CommandFailedException(
                        ("ERROR: the most recent import for database '%s' completed successfully, so there is nothing "
                                        + "to resume. Rerun the import itself if you want to import it again, which "
                                        + "overwrites the database.")
                                .formatted(database.name()));
            }
        }

        /**
         * Refuses a resume under any version other than the one that left the state behind.
         */
        private void validateVersionsMatching(Path contextDir) throws IOException {
            String recordedVersion = ImportContext.readNeo4jVersion(ctx.fs(), contextDir);
            if (recordedVersion == null) {
                throw new CommandFailedException(
                        "ERROR: the import attempt being resumed did not record the Neo4j version it ran with. This "
                                + "is a bug. Import again from the start.");
            }
            String currentVersion = Version.getNeo4jVersion();
            if (!recordedVersion.equals(currentVersion)) {
                throw new CommandFailedException(
                        ("ERROR: the import attempt being resumed was run with Neo4j version '%s', but this is Neo4j "
                                        + "version '%s'. A resumable import can only be resumed by the version that ran "
                                        + "it. Import again from the start or resume this attempt with Neo4j version "
                                        + "'%s'.")
                                .formatted(recordedVersion, currentVersion, recordedVersion));
            }
        }

        /**
         * Refuses a resume that would continue state laid out under settings this run no longer resolves the same
         * way. The CLI arguments come from the attempt itself, so what can have moved is everything around them -
         * 'neo4j.conf', whatever '--additional-config' points at, and the environment those settings derive their
         * defaults from.
         */
        private void verifyConfigStillMatches(Path contextDir) {
            var changed = ImportContext.resumeSensitiveChanges(
                    contextDir, loadNeo4jConfig(importFormat()), this::resumeSafeSetting);
            if (!changed.isEmpty()) {
                throw new CommandFailedException(
                        ("ERROR: the state left behind by the import attempt being resumed was laid out under "
                                        + "settings that no longer hold:%n%s%nRestore them to resume that attempt, or "
                                        + "import again from the start under the settings you want.")
                                .formatted(changed.stream()
                                        .map(change -> "  '%s' was '%s' and is now '%s'"
                                                .formatted(
                                                        change.setting().name(), change.previous(), change.current()))
                                        .collect(Collectors.joining(System.lineSeparator()))));
            }
        }

        /**
         * WIP: the batch importer does not yet act on '--resume' itself, so a "resumed" import is really just the
         * previous attempt's import rerun from scratch. That previous attempt already created (or partially wrote)
         * the destination, so without this a resumed run would immediately fail because the destination already
         * exists. Force an overwrite so '--resume' has a chance of completing until real resume is
         * implemented.
         * <p>
         * The overwrite this forces has to retain the import's temporary area, which holds the state being resumed
         * from. {@link FileImporter#doImport(Base, boolean, boolean)} does that and should be cleaned up together with
         * removing this.
         */
        protected void forceOverwriteDestinationForResume() {}

        /**
         * Whether a resumed import may continue with the given setting resolving differently than it did for the attempt being resumed.
         */
        protected boolean resumeSafeSetting(Setting<?> setting) {
            return false;
        }

        protected boolean isDryRun() {
            return dryRun;
        }

        protected boolean isResumable() {
            return !legacy;
        }

        protected boolean useLegacyImporter(FileInputType inputType, String resolvedDbFormat) {
            return defaultIdType == IdType.ACTUAL
                    || autoSkipHeaders
                    || allowMultibyteDelimiter
                    || isMultiByte(quote)
                    || inputType != FileInputType.CSV
                    || !BLOCK_FORMATS.contains(resolvedDbFormat)
                    || !isResumable();
        }

        long bufferSize() {
            return bufferSize;
        }

        /**
         * @param resolvedDbFormat the format that is either specified in the command line or resolved from the database config
         */
        protected void importConfigurationValidation(
                SchemeFileSystemAbstraction fs, String resolvedDbFormat, Config config) throws CommandFailedException {
            if (requiresNodeParameter()) {
                if (nodes == null) {
                    throw new ParameterException(spec.commandLine(), "Missing required option: '--nodes'");
                }
            }

            if (threads > DEFAULT_IMPORTER_CONFIG.maxNumberOfWorkerThreads()) {
                printf(
                        "WARNING: '%s' is set to %d but the total number of cores on this machine is only %d"
                                + " which could severely impact performance.",
                        THREADS, threads, DEFAULT_IMPORTER_CONFIG.maxNumberOfWorkerThreads());
            }

            if (badTolerance == BadCollector.UNLIMITED_TOLERANCE && skipBadEntriesLogging) {
                printf(
                        "WARNING: '%s' is set to 'true' but the import process will not be stopped upon a bad entry"
                                + " being encountered (due to '%s' being set to unlimited). You will be unable to identify"
                                + "  these bad entries upon completion of the import.",
                        SKIP_BAD_ENTRIES_LOGGING, BAD_TOLERANCE_OPTION);
            }
            // Check if the provided delimiter is multibyte, disallow this
            if (!allowMultibyteDelimiter && isMultiByte(delimiter)) {
                throw new ParameterException(
                        spec.commandLine(), "Delimiter must be a single byte character (In UTF-8)");
            }

            if (BLOCK_FORMATS.contains(resolvedDbFormat) && highIo != OnOffAuto.AUTO) {
                throw new CommandFailedException("ERROR: '--high-parallel-io=%s' is not supported for the '%s' format."
                        .formatted(highIo.name().toLowerCase(Locale.ROOT), resolvedDbFormat));
            }
            CommandLine.ParseResult parseResult = spec.commandLine().getParseResult();
            if (isResumable()) {
                if (autoSkipHeaders) {
                    throw new ParameterException(
                            spec.commandLine(),
                            "ERROR: Resumable import is not supported with '--auto-skip-subsequent-headers'");
                }
                if (allowMultibyteDelimiter) {
                    throw new ParameterException(
                            spec.commandLine(),
                            "ERROR: Resumable import is not supported with multibyte delimiters "
                                    + "(--accept-multibyte-delimiter)");
                }
                if (String.valueOf(quote).getBytes(StandardCharsets.UTF_8).length > 1) {
                    throw new ParameterException(
                            spec.commandLine(),
                            "ERROR: Resumable import is not supported with multibyte quote characters");
                }
                if (defaultIdType == IdType.ACTUAL) {
                    throw new CommandFailedException(
                            "ERROR: Resumable import is not supported with '--id-type=actual'.");
                }
                if (!BLOCK_FORMATS.contains(resolvedDbFormat)) {
                    throw new CommandFailedException(
                            "ERROR: Resumable import is only supported for the 'block' format, but '%s' was specified."
                                    .formatted(resolvedDbFormat));
                }
                if (!parseResult.hasMatchedOption("--read-buffer-size")) {
                    // Default is different for Resumable
                    bufferSize = org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
                } else {
                    // Check buffer is not too big. We need to be able to index into the buffer with an int
                    // even considering encoding conversion can up 6x the buffer size internally
                    if (bufferSize > ByteUnit.mebiBytes(300)) {
                        throw new ParameterException(
                                spec.commandLine(),
                                "ERROR: Resumable import is not supported with '--read-buffer-size' larger than 300MiB");
                    }
                }
            }
        }

        private boolean isMultiByte(char c) {
            return String.valueOf(c).getBytes(StandardCharsets.UTF_8).length > 1;
        }

        private void validateInputType(FileInputType inputType) {
            if (isResumable() && inputType != FileInputType.CSV) {
                throw new ParameterException(
                        spec.commandLine(), "ERROR: Resumable import is only supported for CSV input type");
            }
        }

        protected void postImport(
                SchemeFileSystemAbstraction fileSystem,
                Config config,
                InternalLogProvider logProvider,
                DatabaseLayout databaseLayout)
                throws IOException {}

        public abstract String importType();

        public abstract boolean isIncrementalImport();

        protected abstract boolean includeUpdatesInProgress();

        protected abstract boolean requiresNodeParameter();

        protected abstract String importFormat();

        protected abstract FileImporter.Builder configureFileImporterBuilder(FileImporter.Builder builder)
                throws IOException;

        protected abstract MaybeLocker maybeLockChecker();

        protected abstract void doDryRun(
                Input input,
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                PrintStream stdOut,
                boolean verbose,
                int numShards,
                Monitor monitor)
                throws IOException;

        protected abstract void doDryRunUsingResumableImportEngine(
                Input input,
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                PrintStream stdOut,
                boolean verbose,
                int numShards,
                Monitor monitor,
                Charset encoding,
                Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
                Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType)
                throws IOException;

        protected abstract void doImport(
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                boolean force,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                InternalLogProvider logProvider,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                LogService logService,
                PrintStream stdOut,
                PrintStream stdErr,
                boolean verbose,
                Collector badCollector,
                MemoryTracker memoryTracker,
                Input input,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                int numShards,
                Monitor monitor)
                throws IOException;

        protected abstract void doResumableImport(
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                boolean force,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                InternalLogProvider logProvider,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                LogService logService,
                PrintStream stdOut,
                PrintStream stdErr,
                boolean verbose,
                Collector badCollector,
                MemoryTracker memoryTracker,
                Input input,
                Charset encoding,
                Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
                Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                int numShards,
                Monitor monitor,
                ResumableStateAccessor resumableStateAccessor,
                boolean resume)
                throws IOException;

        protected IndexConfig customiseIndexConfig(Config databaseConfig, IndexConfig indexConfig) {
            return setupIndexConfigForImport(indexConfig);
        }

        private FileImporter.Builder addInputData(FileSystemAbstraction fs, FileImporter.Builder importerBuilder) {
            boolean doCaching = patternStyle != PatternStyle.NONE;
            try (var listing = doCaching ? DirectoryListing.caching() : DirectoryListing.NO_CACHE) {
                var actualInputType = fileInputType;
                for (NodeFilesGroup n : nodes) {
                    Path[] paths = n.toPathArray(fs, patternStyle, listing);
                    FileGroup fileGroup = importerBuilder.toFileGroup(paths);
                    FileInputType inputType = resolveFileInputType(fileInputType, fileGroup);
                    if (actualInputType == null) {
                        actualInputType = inputType;
                    } else if (inputType != actualInputType) {
                        throw unexpectedInputType(actualInputType, inputType, fileInputType != null, true, fileGroup);
                    }
                    importerBuilder.addNodeFiles(n.key, fileGroup);
                }
                for (RelationshipFilesGroup r : relationships) {
                    Path[] paths = r.toPathArray(fs, patternStyle, listing);
                    FileGroup fileGroup = importerBuilder.toFileGroup(paths);
                    FileInputType inputType = resolveFileInputType(fileInputType, fileGroup);
                    if (inputType != actualInputType) {
                        throw unexpectedInputType(actualInputType, inputType, fileInputType != null, false, fileGroup);
                    }
                    importerBuilder.addRelationshipFiles(r.key, fileGroup);
                }

                return importerBuilder.withFileInputType(actualInputType);
            }
        }

        private ConsoleFriendlyException unexpectedInputType(
                FileInputType expectedType,
                FileInputType unexpectedType,
                boolean configuredInCLI,
                boolean inNodes,
                FileGroup fileGroup) {
            var entity = inNodes ? "node" : "relationship";
            String message;
            if (configuredInCLI) {
                message = "The %s files contain a %s file but only files of type %s should be provided."
                        .formatted(entity, unexpectedType, expectedType);
            } else {
                message = "The %s files contain a mixture of both %s and %s files."
                        .formatted(entity, expectedType, unexpectedType);
            }

            return new CommandFailedException(message, ExitCode.USAGE)
                    .addSupplementaryMessage(
                            "A mixture of both %s and %s files in the import is not currently supported [%s]."
                                    .formatted(
                                            expectedType,
                                            unexpectedType,
                                            fileGroup
                                                    .streamPaths()
                                                    .map(Path::getFileName)
                                                    .map(Objects::toString)
                                                    .collect(Collectors.joining(","))));
        }

        private SchemaCommandSource parseSchemaCommands(SchemeFileSystemAbstraction fileSystem, Config config)
                throws IOException {
            if (schemaCommands == null) {
                return ResolvedSchemaCommands.of();
            }
            final var schemaPath = schemaCommandsPath(fileSystem);
            Preconditions.checkState(
                    fileSystem.fileExists(schemaPath), "The path to the Cypher schema commands must exist");

            String cypherText;
            try {
                cypherText = FileSystemUtils.readString(fileSystem, schemaPath, EmptyMemoryTracker.INSTANCE);
            } catch (IOException ex) {
                throw new CommandFailedException("Unable to read schema commands", ex);
            }
            if (cypherText == null || cypherText.isEmpty()) {
                return ResolvedSchemaCommands.of();
            }

            return new DeferredSchemaCommands((adaptor, tokens) -> {
                final var reader = schemaCommandReader(fileSystem, config, adaptor, tokens);
                try {
                    return reader.parse(cypherText);
                } catch (SchemaCommandReaderException ex) {
                    throw new CommandFailedException("Error parsing schema commands", ex);
                }
            });
        }

        protected abstract SchemaCommandReader schemaCommandReader(
                SchemeFileSystemAbstraction fileSystem,
                Config config,
                DeferredSchemaCommands.Adaptor adaptor,
                TokenHolders tokenHolders);

        private Path schemaCommandsPath(SchemeFileSystemAbstraction fileSystem) throws IOException {
            assert schemaCommands != null;

            String commandPath;
            if (schemaCommands.startsWith("'") && schemaCommands.endsWith("'")) {
                commandPath = schemaCommands.substring(1, schemaCommands.length() - 1);
            } else {
                commandPath = schemaCommands;
            }

            final var schemaPath = fileSystem.resolve(commandPath);
            if (!fileSystem.fileExists(schemaPath)) {
                throw new CommandFailedException("The provided schema commands file does not exist.", ExitCode.IOERR);
            }

            if (fileSystem.isDirectory(schemaPath)) {
                throw new CommandFailedException(
                        "The provided schema commands file is not a regular file.", ExitCode.IOERR);
            }

            return schemaPath;
        }

        @VisibleForTesting
        Config loadNeo4jConfig(String format) {
            Config.Builder builder = createPrefilledConfigBuilder();
            if (StringUtils.isNotEmpty(format)) {
                builder.set(GraphDatabaseSettings.db_format, format);
            }
            return builder.build();
        }

        @VisibleForTesting
        org.neo4j.csv.reader.Configuration csvConfiguration(SchemeFileSystemAbstraction fs) {
            final var builder = DEFAULT_CSV_CONFIG.toBuilder()
                    .withDelimiter(delimiter)
                    .withArrayDelimiter(arrayDelimiter)
                    .withVectorDelimiter(vectorDelimiter)
                    .withQuotationCharacter(quote)
                    .withEmptyQuotedStringsAsNull(ignoreEmptyStrings)
                    .withTrimStrings(trimStrings)
                    .withLegacyStyleQuoting(legacyStyleQuoting)
                    .withBufferSize(toIntExact(bufferSize));

            if (isResumable()) {
                // We use the legacy multiline behaviour only for the nodes (and there the old parser is only used
                // for validateAndEstimate). The relationships use the old parser, and use the user provided values for
                // --multiline-fields and --multiline-fields-format.
                builder.withLegacyMultilineBehaviour(EntityType.NODE);
            }
            if (multilineFieldOptions != null) {
                final var multilineFields = multilineFieldOptions.multilineFields;
                switch (multilineFieldOptions.multilineFormat) {
                    case V1 -> {
                        if (Boolean.TRUE.toString().equalsIgnoreCase(multilineFields)) {
                            builder.withLegacyMultilineBehaviour(EntityType.NODE)
                                    .withLegacyMultilineBehaviour(EntityType.RELATIONSHIP);
                        } else if (!Boolean.FALSE.toString().equalsIgnoreCase(multilineFields)) {
                            throw new IllegalArgumentException(
                                    "Illegal format for %s when using the v1 format - must be either true or false"
                                            .formatted(MULTILINE_FIELDS));
                        }
                    }
                    case V2 -> {
                        final var paths = Arrays.stream(
                                        parseFilesList(fs, multilineFields, patternStyle, DirectoryListing.NO_CACHE))
                                .map(StorageUtils::toString)
                                .collect(toSet());
                        builder.withMultilineDocuments(paths::contains);
                    }
                }
            }

            return builder.build();
        }

        private org.neo4j.batchimport.api.Configuration importConfiguration(Config databaseConfig, Path contextDir) {
            return new Configuration.Overridden(Configuration.DEFAULT) {
                @Override
                public int maxNumberOfWorkerThreads() {
                    return threads;
                }

                @Override
                public long maxOffHeapMemory() {
                    return maxOffHeapMemory;
                }

                @Override
                public boolean highIO() {
                    // super.highIO will look at the device and make a decision
                    return highIo == OnOffAuto.AUTO ? super.highIO() : highIo == OnOffAuto.ON;
                }

                @Override
                public IndexConfig indexConfig() {
                    return customiseIndexConfig(databaseConfig, IndexConfig.create());
                }

                @Override
                public boolean strictNodeCheck() {
                    return strict;
                }

                @Override
                public boolean enableInstrumentation() {
                    return !disableInstrumentation;
                }

                @Override
                public boolean instrumentationCaptureJFRs() {
                    return captureJFRs;
                }

                @Override
                public boolean instrumentationCaptureThreadDumps() {
                    return captureThreadDumps;
                }

                @Override
                public int intermediaryBufferSize() {
                    if (isResumable()) {
                        return (int) ByteUnit.mebiBytes(1);
                    }
                    return super.intermediaryBufferSize();
                }

                @Override
                public boolean captureProfile() {
                    return captureProfile;
                }

                @Override
                public Path captureProfileResultPath() {
                    return captureProfileResultPath != null ? captureProfileResultPath.toAbsolutePath() : null;
                }

                @Override
                public Path contextDirectory() {
                    return contextDir;
                }

                @Override
                public int forcedNumberOfNodeIdRanges() {
                    if (overrideNumRanges != -1) {
                        return overrideNumRanges;
                    }
                    return super.forcedNumberOfNodeIdRanges();
                }

                @Override
                public Path tempDirectory(Path databaseDirectory) {
                    if (tempPath != null) {
                        // The idea is that when providing a specific directory it may be the case that one
                        // import configuration could be used for multiple internal imports
                        // (e.g. multi-stage incremental). Therefor guard for this fact by including the db directory
                        // name on the path too.
                        return tempPath.resolve(
                                "temp-" + databaseDirectory.getFileName().toString());
                    }
                    return super.tempDirectory(databaseDirectory);
                }
            };
        }

        private FileInputType resolveFileInputType(FileInputType expectedType, FileGroup fileGroup) {
            Predicate<Path> checkForParquet = path ->
                    path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".parquet");
            if (expectedType == FileInputType.PARQUET) {
                // Parquet imports allows the first path of a group to be a header CSV - which obvs isn't .parquet
                return fileGroup.fileCount() == 1
                                || fileGroup.streamPaths().skip(1).anyMatch(checkForParquet)
                        ? FileInputType.PARQUET
                        : FileInputType.CSV;
            }

            // default to CSV otherwise
            return fileGroup.streamPaths().anyMatch(checkForParquet) ? FileInputType.PARQUET : FileInputType.CSV;
        }
    }

    @Command(
            name = "full",
            description = "High-speed initial import of fault-free data from CSV files into a non-existent or empty"
                    + " database.")
    public static class Full extends Base {
        @Option(
                names = "--format",
                showDefaultValue = NEVER,
                description = "Name of database format. The imported database will be created in the specified format "
                        + "or use the format set in the configuration. Valid formats are `standard`, `aligned`, "
                        + "`high_limit`, and `block`.")
        protected String format;

        // Was force
        @Option(
                names = "--overwrite-destination",
                arity = "0..1",
                showDefaultValue = ALWAYS,
                paramLabel = "true|false",
                fallbackValue = "true",
                description = "Delete any existing database files prior to the import.")
        protected boolean overwriteDestination;

        public Full(ExecutionContext ctx) {
            super(ctx);
        }

        @Override
        protected boolean requiresNodeParameter() {
            return true;
        }

        @Override
        protected void forceOverwriteDestinationForResume() {
            overwriteDestination = true;
        }

        @Override
        public String importType() {
            return "Full import";
        }

        @Override
        public boolean isIncrementalImport() {
            return false;
        }

        @Override
        protected boolean includeUpdatesInProgress() {
            return false;
        }

        @Override
        protected String importFormat() {
            return format;
        }

        @Override
        protected FileImporter.Builder configureFileImporterBuilder(FileImporter.Builder builder) {
            return withStorageEngineFactory(builder.withForce(overwriteDestination)
                    .withCursorContextFactory(new CursorContextFactory(
                            PageCacheTracer.NULL, new FixedVersionContextSupplier(BASE_TX_ID))));
        }

        @Override
        protected MaybeLocker maybeLockChecker() {
            return databaseLayout -> {
                // Create the db folder if it doesn't exist, to be able to create and lock the lockfile.
                ctx.fs().mkdirs(databaseLayout.databaseDirectory());
                return LockChecker.checkDatabaseLock(databaseLayout);
            };
        }

        @Override
        protected void doDryRun(
                Input input,
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                PrintStream stdOut,
                boolean verbose,
                int numShards,
                Monitor monitor)
                throws IOException {
            var batchImporter = storageEngineFactory.batchImporter(
                    databaseLayout,
                    fileSystem,
                    false,
                    PageCacheTracer.NULL,
                    importConfig,
                    NullLogService.getInstance(),
                    stdOut,
                    verbose,
                    DefaultAdditionalIds.EMPTY,
                    new LogTailMetadataFactoryImpl(fileSystem),
                    databaseConfig,
                    monitor,
                    jobScheduler,
                    Collector.EMPTY,
                    LogFilesInitializer.NULL,
                    IndexImporterFactoryImpl.EMPTY,
                    EmptyMemoryTracker.INSTANCE,
                    contextFactory,
                    indexProvidersAccess,
                    numShards,
                    DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                    HardwareValidation.INFORMATION);
            batchImporter.doDryRun(input, stdOut);
        }

        @Override
        protected void doDryRunUsingResumableImportEngine(
                Input input,
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                PrintStream stdOut,
                boolean verbose,
                int numShards,
                Monitor monitor,
                Charset encoding,
                Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
                Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType)
                throws IOException {
            var batchImporter = storageEngineFactory.batchImporter(
                    databaseLayout,
                    fileSystem,
                    false,
                    PageCacheTracer.NULL,
                    importConfig,
                    NullLogService.getInstance(),
                    stdOut,
                    verbose,
                    DefaultAdditionalIds.EMPTY,
                    new LogTailMetadataFactoryImpl(fileSystem),
                    databaseConfig,
                    monitor,
                    jobScheduler,
                    Collector.EMPTY,
                    LogFilesInitializer.NULL,
                    IndexImporterFactoryImpl.EMPTY,
                    EmptyMemoryTracker.INSTANCE,
                    contextFactory,
                    indexProvidersAccess,
                    numShards,
                    DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                    HardwareValidation.INFORMATION);
            batchImporter.doDryRunUsingResumableImportEngine(
                    input, encoding, nodeFileGroupsByAdditionalLabels, relationshipFileGroupsByDefaultType, stdOut);
        }

        @Override
        protected void doResumableImport(
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                boolean force,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                InternalLogProvider logProvider,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                LogService logService,
                PrintStream stdOut,
                PrintStream stdErr,
                boolean verbose,
                Collector badCollector,
                MemoryTracker memoryTracker,
                Input input,
                Charset encoding,
                Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
                Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                int numShards,
                Monitor monitor,
                ResumableStateAccessor resumableStateAccessor,
                boolean resume)
                throws IOException {
            storageEngineFactory
                    .batchImporter(
                            databaseLayout,
                            fileSystem,
                            force,
                            pageCacheTracer,
                            importConfig,
                            logService,
                            stdOut,
                            verbose,
                            DefaultAdditionalIds.EMPTY,
                            new LogTailMetadataFactoryImpl(fileSystem),
                            databaseConfig,
                            new PrintingImportLogicMonitor(stdOut, stdErr, monitor),
                            jobScheduler,
                            badCollector,
                            TransactionLogInitializer.getLogFilesInitializer(),
                            new IndexImporterFactoryImpl(),
                            memoryTracker,
                            contextFactory,
                            indexProvidersAccess,
                            numShards,
                            DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                            HardwareValidation.WARNING)
                    // resume is not yet supported by the batch importer itself
                    .doResumableImport(
                            input,
                            encoding,
                            nodeFileGroupsByAdditionalLabels,
                            relationshipFileGroupsByDefaultType,
                            resumableStateAccessor);
        }

        @Override
        protected void doImport(
                FileSystemAbstraction fileSystem,
                DatabaseLayout databaseLayout,
                boolean force,
                Config databaseConfig,
                StorageEngineFactory storageEngineFactory,
                JobScheduler jobScheduler,
                InternalLogProvider logProvider,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                Configuration importConfig,
                LogService logService,
                PrintStream stdOut,
                PrintStream stdErr,
                boolean verbose,
                Collector badCollector,
                MemoryTracker memoryTracker,
                Input input,
                Supplier<IndexProvidersAccess> indexProvidersAccess,
                int numShards,
                Monitor monitor)
                throws IOException {
            storageEngineFactory
                    .batchImporter(
                            databaseLayout,
                            fileSystem,
                            force,
                            pageCacheTracer,
                            importConfig,
                            logService,
                            stdOut,
                            verbose,
                            DefaultAdditionalIds.EMPTY,
                            new LogTailMetadataFactoryImpl(fileSystem),
                            databaseConfig,
                            new PrintingImportLogicMonitor(stdOut, stdErr, monitor),
                            jobScheduler,
                            badCollector,
                            TransactionLogInitializer.getLogFilesInitializer(),
                            new IndexImporterFactoryImpl(),
                            memoryTracker,
                            contextFactory,
                            indexProvidersAccess,
                            numShards,
                            DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                            HardwareValidation.WARNING)
                    .doImport(input);
        }

        @Override
        protected SchemaCommandReader schemaCommandReader(
                SchemeFileSystemAbstraction fileSystem,
                Config config,
                DeferredSchemaCommands.Adaptor adaptor,
                TokenHolders tokenHolders) {
            return new SchemaCommandReader(
                    fileSystem,
                    SchemaCommandParser.createCommunity(CypherConfiguration.fromConfig(config)),
                    ReaderConfig.communityImporter(config));
        }

        protected FileImporter.Builder withStorageEngineFactory(FileImporter.Builder builder) {
            return builder.withStorageEngineFactory(
                    StorageEngineFactory.selectStorageEngine(builder.getDatabaseConfig()));
        }
    }

    @VisibleForTesting
    public static IndexConfig setupIndexConfigForImport(IndexConfig indexConfig) {
        return indexConfig.withLabelIndex().withRelationshipTypeIndex();
    }

    @Option(
            names = {"-h", "--help"},
            usageHelp = true,
            description = "Show this help message and exit.")
    private boolean helpRequested;
}
