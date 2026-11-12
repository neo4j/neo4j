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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.importer.ImportCommand.Base.DEFAULT_CSV_CONFIG;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.cli.CommandFailedException;
import org.neo4j.cli.ContextInjectingFactory;
import org.neo4j.cli.ExecutionContext;
import org.neo4j.cloud.storage.SchemeFileSystemAbstraction;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.kernel.internal.Version;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import picocli.CommandLine;
import picocli.CommandLine.Help;
import picocli.CommandLine.ParameterException;

@TestDirectoryExtension
class ImportCommandTest {
    @Inject
    private TestDirectory testDir;

    @Test
    void usageHelp() {
        final var command = new ImportCommand();
        final var help = getUsageHelp(command);
        // All non-hidden subcommands
        var subcommands = help.subcommands().keySet();
        // Incremental should not be shown in community
        var expectedSubcommands = Set.of("full", "help");
        assertThat(subcommands).hasSameElementsAs(expectedSubcommands);
    }

    @Test
    void readBufferSizeDefaultShouldBeSet() {
        // We want "--help" to print the default value that is applied when we don't use
        // "--legacy=false".
        final var command = new ImportCommand.Full(getExecutionContext());
        final var help = getUsageHelp(command);
        Object readBufferSizeDefault =
                help.commandSpec().optionsMap().get("--read-buffer-size").initialValue();
        assertThat(readBufferSizeDefault).isEqualTo((long) DEFAULT_CSV_CONFIG.bufferSize());
    }

    @Test
    void printUsageHelpForSubcommandFull() {
        final var command = new ImportCommand.Full(getExecutionContext());
        final var help = getUsageHelp(command);
        final var options = getOptions(help);
        var expectedOptions = List.of(
                "-h",
                "--expand-commands",
                "--verbose",
                "--additional-config",
                "--dry-run",
                "--report-file",
                "--id-type",
                "--input-encoding",
                "--ignore-extra-columns",
                "--multiline-fields",
                "--multiline-fields-format",
                "--ignore-empty-strings",
                "--trim-strings",
                "--legacy-style-quoting",
                "--delimiter",
                "--array-delimiter",
                "--vector-delimiter",
                "--quote",
                "--schema",
                "--read-buffer-size",
                "--max-off-heap-memory",
                "--high-parallel-io",
                "--threads",
                "--bad-tolerance",
                "--skip-bad-entries-logging",
                "--skip-bad-relationships",
                "--skip-duplicate-nodes",
                "--strict",
                "--normalize-types",
                "--nodes",
                "--temp-path",
                "--relationships",
                "--auto-skip-subsequent-headers",
                "--input-type",
                "--overwrite-destination",
                "--format",
                "--path-pattern-style",
                "--profile",
                "--profile-results-path");
        final var positionals = getPositionals(help);
        final var expectedPositionals = List.of("<database>");

        assertThat(options.toArray()).containsOnly(expectedOptions.toArray());
        assertThat(positionals.toArray()).containsOnly(expectedPositionals.toArray());
    }

    @Test
    void shouldAllowDifferentCasingForIdType() {
        var tempFileName = testDir.createFile("dummy").toString();
        var requiredArgs = List.of("--nodes", tempFileName, "--relationships", tempFileName);
        assertIdTypeAliases(requiredArgs, List.of("ACTUAL", "actual"), IdType.ACTUAL);
        assertIdTypeAliases(requiredArgs, List.of("STRING", "string"), IdType.STRING);
        assertIdTypeAliases(requiredArgs, List.of("INTEGER", "integer"), IdType.INTEGER);
    }

    @Test
    void shouldAllowDifferentCasingForInputType() {
        var tempFileName = testDir.createFile("dummy").toString();
        var requiredArgs = List.of("--nodes", tempFileName, "--relationships", tempFileName);
        assertInputTypeAliases(requiredArgs, List.of("CSV", "csv"), FileImporter.FileInputType.CSV);
        assertInputTypeAliases(requiredArgs, List.of("PARQUET", "parquet"), FileImporter.FileInputType.PARQUET);
    }

    @Test
    void shouldKeepSpecifiedNeo4jHomeWhenAdditionalConfigIsPresent() {
        // given
        final var homeDir = testDir.directory("other", "place");
        final var additionalConfigFile = testDir.createFile("empty.conf");
        final var ctx = new ExecutionContext(
                homeDir, testDir.directory("conf"), System.out, System.err, testDir.getFileSystem());
        // Does not matter which command Full/Incremental
        final var command = new ImportCommand.Full(ctx);
        final var foo = testDir.createFile("foo.csv");

        CommandLine.populateCommand(
                command,
                "--additional-config",
                additionalConfigFile.toAbsolutePath().toString(),
                "--nodes=" + foo.toAbsolutePath());

        // when
        Config resultingConfig = command.loadNeo4jConfig("");

        // then
        assertThat(resultingConfig.get(GraphDatabaseSettings.neo4j_home)).isEqualTo(homeDir);
    }

    @Test
    void shouldKeepSpecifiedNeo4jHomeWhenNoAdditionalConfigIsPresent() {
        // given
        final var homeDir = testDir.directory("other", "place");
        final var ctx = new ExecutionContext(
                homeDir, testDir.directory("conf"), System.out, System.err, testDir.getFileSystem());
        // Does not matter which command Full/Incremental
        final var command = new ImportCommand.Full(ctx);
        final var foo = testDir.createFile("foo.csv");

        CommandLine.populateCommand(command, "--nodes=" + foo.toAbsolutePath());

        // when
        Config resultingConfig = command.loadNeo4jConfig("");

        // then
        assertThat(resultingConfig.get(GraphDatabaseSettings.neo4j_home)).isEqualTo(homeDir);
    }

    @Test
    void shouldRejectMultibyteDelimiter() {
        // given
        var nodes = testDir.createFile("nodes.csv");
        var rels = testDir.createFile("rels.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        // when/then - using a 3-byte UTF-8 character (€ = U+20AC)
        CommandLine.populateCommand(command, "--nodes=" + nodes, "--relationships=" + rels, "--delimiter=U+20AC");

        assertThatThrownBy(() -> command.importConfigurationValidation(
                        new SchemeFileSystemAbstraction(testDir.getFileSystem()), "block", Config.defaults()))
                .isInstanceOf(CommandLine.ParameterException.class)
                .hasMessageContaining("Delimiter must be a single byte character (In UTF-8)");
    }

    @Test
    void shouldAcceptSingleByteDelimiter() {
        // given
        var nodes = testDir.createFile("nodes.csv");
        var rels = testDir.createFile("rels.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        // when - using a single-byte character (pipe = U+007C)
        CommandLine.populateCommand(command, "--nodes=" + nodes, "--relationships=" + rels, "--delimiter=U+007C");

        // then - should not throw
        command.importConfigurationValidation(
                new SchemeFileSystemAbstraction(testDir.getFileSystem()), "block", Config.defaults());
    }

    @Test
    void shouldAcceptMultibyteDelimiterWhenExplicitlyAllowed() {
        // given
        var nodes = testDir.createFile("nodes.csv");
        var rels = testDir.createFile("rels.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        // when - using a multibyte character but with the flag enabled
        CommandLine.populateCommand(
                command,
                "--nodes=" + nodes,
                "--relationships=" + rels,
                "--delimiter=U+20AC",
                "--accept-multibyte-delimiter");

        // then - should not throw
        command.importConfigurationValidation(
                new SchemeFileSystemAbstraction(testDir.getFileSystem()), "block", Config.defaults());
    }

    @Test
    void shouldAcceptResumableWithoutMultilineFieldsAndUseLegacyForNodesButNotForRelationships() {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false");

        var csvConfig = command.csvConfiguration(new SchemeFileSystemAbstraction(testDir.getFileSystem()));
        // and multiline-fields should be true for nodes, but not for relationships
        assertThat(csvConfig.legacyMultilineFields(EntityType.NODE)).isTrue();
        assertThat(csvConfig.legacyMultilineFields(EntityType.RELATIONSHIP)).isFalse();
    }

    @Test
    void shouldAcceptResumableWithMultilineFieldsFalseAndUseLegacyForNodesButNotForRelationships() {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false", "--multiline-fields=false");

        var csvConfig = command.csvConfiguration(new SchemeFileSystemAbstraction(testDir.getFileSystem()));
        // and multiline-fields should be true for nodes, but not for relationships
        assertThat(csvConfig.legacyMultilineFields(EntityType.NODE)).isTrue();
        assertThat(csvConfig.legacyMultilineFields(EntityType.RELATIONSHIP)).isFalse();
    }

    @Test
    void shouldAcceptResumableWithMultilineFieldsTrueAndUseLegacyForNodesAndForRelationships() {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false", "--multiline-fields=true");

        var csvConfig = command.csvConfiguration(new SchemeFileSystemAbstraction(testDir.getFileSystem()));
        // and multiline-fields should be true for nodes and relationships
        assertThat(csvConfig.legacyMultilineFields(EntityType.NODE)).isTrue();
        assertThat(csvConfig.legacyMultilineFields(EntityType.RELATIONSHIP)).isTrue();
    }

    @Test
    void shouldAcceptResumableWithMultilineFieldsFormatV2AndUseLegacyForNodesAndV2ForRelationships() {
        var nodes = testDir.createFile("nodes.csv");
        var rels1 = testDir.createFile("rels1.csv");
        var rels2 = testDir.createFile("rels2.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(
                command,
                "--nodes=" + nodes,
                "--relationships=" + rels1,
                "--relationships=" + rels2,
                "--legacy=false",
                "--multiline-fields-format=v2",
                "--multiline-fields=" + rels1);

        var csvConfig = command.csvConfiguration(new SchemeFileSystemAbstraction(testDir.getFileSystem()));
        assertThat(csvConfig.legacyMultilineFields(EntityType.NODE)).isTrue();
        assertThat(csvConfig.legacyMultilineFields(EntityType.RELATIONSHIP)).isFalse();
        assertThat(csvConfig.multilineDocuments().test(nodes.toString())).isFalse();
        assertThat(csvConfig.multilineDocuments().test(rels1.toString())).isTrue();
        assertThat(csvConfig.multilineDocuments().test(rels2.toString())).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "multiversion_block"})
    void shouldAcceptResumableForBlockFormats(String dbFormat) {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false");

        // then - should not throw
        command.importConfigurationValidation(
                new SchemeFileSystemAbstraction(testDir.getFileSystem()), dbFormat, Config.defaults());
    }

    @ParameterizedTest
    @ValueSource(strings = {"aligned", "standard", "high_limit"})
    void shouldRejectResumableForNonBlockFormats(String dbFormat) {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false");

        assertThatThrownBy(() -> command.importConfigurationValidation(
                        new SchemeFileSystemAbstraction(testDir.getFileSystem()), dbFormat, Config.defaults()))
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("Resumable import is only supported for the 'block' format, "
                        + "but '%s' was specified.".formatted(dbFormat));
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "multiversion_block"})
    void shouldRejectHighParallelIoForBlockFormats(String dbFormat) {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--high-parallel-io=on");

        assertThatThrownBy(() -> command.importConfigurationValidation(
                        new SchemeFileSystemAbstraction(testDir.getFileSystem()), dbFormat, Config.defaults()))
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining(
                        "'--high-parallel-io=on' is not supported for the '%s' format.".formatted(dbFormat));
    }

    @Test
    void bufferSizeDefaultIsOverwrittenForResumable() {
        var nodes = testDir.createFile("nodes.csv");
        var command = new ImportCommand.Full(getExecutionContext());

        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false");

        // when
        command.importConfigurationValidation(
                new SchemeFileSystemAbstraction(testDir.getFileSystem()), "block", Config.defaults());
        // then
        assertThat(command.bufferSize())
                .isEqualTo(org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE);
    }

    @Test
    void resumeAbortsWhenNoPreviousImportAttemptExists() {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        CommandLine.populateCommand(command, "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("nothing to resume found");
    }

    @Test
    void resumeFailsWhenPreviousImportAttemptDidNotUseResumable() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        writePreviousAttemptCliArgs(command.loadNeo4jConfig("block"), "--nodes=old.csv");
        CommandLine.populateCommand(command, "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("'--resume' is only supported")
                .hasMessageContaining("--legacy=false");
    }

    @Test
    void resumeRerunsPreviousResumableAttemptVerbatim() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        writePreviousAttemptCliArgs(
                command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false", "--overwrite-destination");
        CommandLine.populateCommand(command, "--resume");

        command.rerunFromPreviousAttempt();

        assertThat(command.overwriteDestination).isTrue();
        assertThat(command.isResumable()).isTrue();
    }

    @Test
    void resumeAbortsWhenThePreviousImportAttemptCompleted() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path contextDir = writePreviousAttemptCliArgs(
                command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false", "--overwrite-destination");
        Files.writeString(contextDir.resolve(ImportContext.SUCCESS_FILE_NAME), "");
        CommandLine.populateCommand(command, "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("completed successfully")
                .hasMessageContaining("nothing to resume");
    }

    @Test
    void resumeAcceptsTheDatabaseToResume() {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        CommandLine.populateCommand(command, "--resume", "otherdb");

        // the database is not an option, so it is not rejected - it says which database's attempt to look for
        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("otherdb");
    }

    @Test
    void resumeRejectsOptionsThatAreNotAllowedAlongsideIt() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path nodes = testDir.createFile("nodes.csv");
        writePreviousAttemptCliArgs(command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false");
        CommandLine.populateCommand(command, "--nodes=" + nodes, "--verbose", "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(ParameterException.class)
                .hasMessageContaining("can only be combined with")
                .hasMessageContaining("--skip-bad-relationships")
                .hasMessageContaining("--skip-duplicate-nodes")
                .hasMessageContaining("Remove: --nodes, --verbose");
    }

    @Test
    void resumeAcceptsAllowedOptionsAndTheyOverrideThePreviousAttempt() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        writePreviousAttemptCliArgs(
                command.loadNeo4jConfig("block"),
                "--nodes=old.csv",
                "--legacy=false",
                "--skip-duplicate-nodes=false",
                "--skip-bad-relationships");
        CommandLine.populateCommand(command, "--skip-duplicate-nodes", "--skip-bad-relationships=false", "--resume");

        command.rerunFromPreviousAttempt();

        assertThat(command.skipDuplicateNodes).isTrue();
        assertThat(command.skipBadRelationships).isFalse();
    }

    @Test
    void resumeKeepsThePreviousAttemptsValueForAllowedOptionsItIsNotGiven() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        writePreviousAttemptCliArgs(
                command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false", "--skip-duplicate-nodes");
        CommandLine.populateCommand(command, "--resume");

        command.rerunFromPreviousAttempt();

        assertThat(command.skipDuplicateNodes).isTrue();
        assertThat(command.skipBadRelationships).isFalse();
    }

    @Test
    void resumeSetToFalseLeavesOtherOptionsAlone() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path nodes = testDir.createFile("nodes.csv");
        CommandLine.populateCommand(command, "--nodes=" + nodes, "--resume=false");

        command.rerunFromPreviousAttempt();

        assertThat(command.overwriteDestination).isFalse();
    }

    @Test
    void resumeIsNoOpWhenNotRequested() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path nodes = testDir.createFile("nodes.csv");
        CommandLine.populateCommand(command, "--nodes=" + nodes, "--legacy=false");

        // then - should not throw even though no previous import attempt exists, and not rerun anything
        command.rerunFromPreviousAttempt();

        assertThat(command.overwriteDestination).isFalse();
    }

    @Test
    void resumeAbortsWhenTheStateWasLaidOutUnderDifferentSettings() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Config databaseConfig = command.loadNeo4jConfig("block");
        Path contextDir =
                writePreviousAttemptCliArgs(databaseConfig, "--nodes=old.csv", "--legacy=false", "--format=block");
        // the attempt ran with its data somewhere this run no longer looks, so its store and intermediary data are
        // not where a resume would continue them
        var asRecorded = ImportContext.configValuesStringMapping(databaseConfig);
        asRecorded.put(GraphDatabaseSettings.data_directory.name(), "/somewhere/else");
        Files.writeString(contextDir.resolve(ImportContext.CONFIG_FILE_NAME), ImportContext.asConfigFile(asRecorded));
        CommandLine.populateCommand(command, "--resume");
        // the message names the setting's resolved value, which a rooted path is only half of on a platform where a
        // root is per-drive
        Path recordedDataDirectory =
                databaseConfig.get(GraphDatabaseSettings.neo4j_home).resolve("/somewhere/else");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("settings that no longer hold")
                .hasMessageContaining(GraphDatabaseSettings.data_directory.name())
                .hasMessageContaining(recordedDataDirectory.toString());
    }

    @Test
    void resumeProceedsWhenTheSettingsTheStateDependsOnAreUnchanged() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Config databaseConfig = command.loadNeo4jConfig("block");
        Path contextDir =
                writePreviousAttemptCliArgs(databaseConfig, "--nodes=old.csv", "--legacy=false", "--format=block");
        Files.writeString(
                contextDir.resolve(ImportContext.CONFIG_FILE_NAME),
                ImportContext.asConfigFile(ImportContext.configValuesStringMapping(databaseConfig)));
        CommandLine.populateCommand(command, "--resume");

        command.rerunFromPreviousAttempt();

        assertThat(command.isResumable()).isTrue();
    }

    @Test
    void resumeAbortsWhenTheAttemptRanWithADifferentNeo4jVersion() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path contextDir =
                writePreviousAttemptCliArgs(command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false");
        Files.writeString(contextDir.resolve(ImportContext.NEO4J_VERSION_FILE_NAME), "some-other-version");
        CommandLine.populateCommand(command, "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("was run with Neo4j version 'some-other-version'")
                .hasMessageContaining("but this is Neo4j version '%s'".formatted(Version.getNeo4jVersion()));
    }

    @Test
    void resumeAbortsWhenTheAttemptRecordedNoNeo4jVersion() throws IOException {
        ExecutionContext ctx = homedExecutionContext();
        ImportCommand.Full command = new ImportCommand.Full(ctx);
        Path contextDir =
                writePreviousAttemptCliArgs(command.loadNeo4jConfig("block"), "--nodes=old.csv", "--legacy=false");
        Files.delete(contextDir.resolve(ImportContext.NEO4J_VERSION_FILE_NAME));
        CommandLine.populateCommand(command, "--resume");

        assertThatThrownBy(command::rerunFromPreviousAttempt)
                .isInstanceOf(CommandFailedException.class)
                .hasMessageContaining("did not record the Neo4j version it ran with");
    }

    private Path writePreviousAttemptCliArgs(Config databaseConfig, String... cliArgs) throws IOException {
        Path logsDir = databaseConfig.get(GraphDatabaseSettings.logs_directory);
        Path contextDir =
                logsDir.resolve(GraphDatabaseSettings.DEFAULT_DATABASE_NAME + "-admin-import-20200101.000000");
        Files.createDirectories(contextDir);
        Files.writeString(contextDir.resolve(ImportContext.CLI_ARGS_FILE_NAME), String.join("\n", cliArgs));
        Files.writeString(contextDir.resolve(ImportContext.NEO4J_VERSION_FILE_NAME), Version.getNeo4jVersion());
        return contextDir;
    }

    private ExecutionContext homedExecutionContext() {
        return new ExecutionContext(
                testDir.homePath(), testDir.directory("conf"), System.out, System.err, testDir.getFileSystem());
    }

    private void assertIdTypeAliases(List<String> requiredArgs, List<String> aliases, IdType idType) {
        for (var alias : aliases) {
            var command = new ImportCommand.Full(getExecutionContext());
            var args = Stream.concat(Stream.of("--id-type", alias), requiredArgs.stream());
            new CommandLine(command).parseArgs(args.toArray(String[]::new));
            assertThat(command.defaultIdType).isEqualTo(idType);
        }
    }

    private void assertInputTypeAliases(
            List<String> requiredArgs, List<String> aliases, FileImporter.FileInputType inputType) {
        for (var alias : aliases) {
            var command = new ImportCommand.Full(getExecutionContext());
            var args = Stream.concat(Stream.of("--input-type", alias), requiredArgs.stream());
            new CommandLine(command).parseArgs(args.toArray(String[]::new));
            assertThat(command.fileInputType).isEqualTo(inputType);
        }
    }

    private ExecutionContext getExecutionContext() {
        return new ExecutionContext(Path.of("."), Path.of("."));
    }

    private Help getUsageHelp(Object command) {
        final var ctx = getExecutionContext();
        return new CommandLine(command, new ContextInjectingFactory(ctx)).getHelp();
    }

    private Set<String> getOptions(Help help) {
        var options = new HashSet<String>();
        for (var option : help.commandSpec().options()) {
            if (option.hidden()) {
                continue;
            }
            // Pick the first name
            options.add(option.names()[0]);
        }
        return options;
    }

    private Set<String> getPositionals(Help help) {
        var positionals = new HashSet<String>();
        for (var positional : help.commandSpec().positionalParameters()) {
            if (positional.hidden()) {
                continue;
            }
            positionals.add(positional.paramLabel());
        }
        return positionals;
    }
}
