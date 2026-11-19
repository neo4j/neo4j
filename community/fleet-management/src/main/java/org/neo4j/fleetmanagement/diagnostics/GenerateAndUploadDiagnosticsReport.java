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
package org.neo4j.fleetmanagement.diagnostics;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import org.neo4j.commandline.dbms.DiagnosticsReportGenerator;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.fleetmanagement.actions.FleetAction;
import org.neo4j.fleetmanagement.actions.FleetActionHandler;
import org.neo4j.fleetmanagement.actions.FleetActionResult;
import org.neo4j.fleetmanagement.communication.Helpers;
import org.neo4j.fleetmanagement.transactions.ITransactor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.diagnostics.DiagnosticsLiveConnection;
import org.neo4j.kernel.diagnostics.DiagnosticsReporterProgress;
import org.neo4j.kernel.diagnostics.EmbeddedDiagnosticsLiveConnection;
import org.neo4j.logging.internal.LogService;

public class GenerateAndUploadDiagnosticsReport extends FleetActionHandler {
    private static final int UPLOAD_CONNECTION_TIMEOUT =
            (int) Duration.of(10, ChronoUnit.SECONDS).toMillis();
    private static final int UPLOAD_READ_TIMEOUT =
            (int) Duration.of(120, ChronoUnit.SECONDS).toMillis();
    private static final Set<String> ALLOWED_DIAGNOSTICS_UPLOAD_BUCKETS = Set.of(
            "production-fleet-management-api-diagnostic-reports", "staging-fleet-management-api-diagnostic-reports");
    private static final Pattern UPLOAD_DESTINATION_PATTERN = Pattern.compile(
            "^(?<url>https://storage\\.googleapis\\.com)/(?<bucket>[a-z0-9]+-fleet-management-api-diagnostic-reports)/.*\\?(?<query>[\\S\\H]+)$");
    private static final Set<String> REPORT_CLASSIFIERS = Set.of(
            "logs",
            "config",
            "plugins",
            "tree",
            "metrics",
            "ps",
            "version",
            "databases",
            "servers",
            "indexes",
            "graphcounts");
    private static final Set<String> UNAVAILABLE_CLASSIFIERS_COMMUNITY = Set.of("metrics");
    private static final Pattern ANY_URL_PATTERN = Pattern.compile("https?://\\S+");

    private final LogService logService;
    private final Config config;
    private final FileSystemAbstraction fs;
    private final DatabaseManagementService databaseManagementService;
    private final ITransactor transactor;

    public GenerateAndUploadDiagnosticsReport(
            LogService logService,
            Config config,
            FileSystemAbstraction fs,
            DatabaseManagementService databaseManagementService,
            ITransactor transactor) {
        this.logService = logService;
        this.config = config;
        this.fs = fs;
        this.databaseManagementService = databaseManagementService;
        this.transactor = transactor;
    }

    static Set<String> classifiersFor(String edition) {
        var classifiers = new HashSet<String>();
        for (var classifier : REPORT_CLASSIFIERS) {
            if ("community".equals(edition) && UNAVAILABLE_CLASSIFIERS_COMMUNITY.contains(classifier)) {
                continue;
            }
            classifiers.add(classifier);
        }
        return classifiers;
    }

    public FleetActionResult execute(FleetAction action) {
        var log = logService.getUserLog(DiagnosticsReportGenerator.class);
        var result = new FleetActionResult(action.id, FleetActionResult.Status.running, null, null);
        GenerateAndUploadReportActionPayload payload;
        try {
            payload = action.deserializePayload(GenerateAndUploadReportActionPayload.class);
        } catch (Exception e) {
            log.error("Unable to parse payload", e);
            result.status = FleetActionResult.Status.failed;
            result.error = e.getMessage();
            result.output = "Unable to parse payload";
            return result;
        }

        if (payload == null) {
            result.status = FleetActionResult.Status.failed;
            result.error = "No payload";
            result.output = null;
            return result;
        }

        log.info("Generating diagnostics report...");
        File reportFile = null;
        Path reportDir = null;
        try {
            Path homeDir = config.get(GraphDatabaseSettings.neo4j_home);
            Path confDir = config.get(GraphDatabaseSettings.configuration_directory);
            var ctx = FleetDiagnosticsExecutionContext.create(homeDir, confDir, this.fs);
            UUID.fromString(action.id); // to validate the id format & prevent path injection
            reportDir = homeDir.resolve("diagnostics/" + action.id + "-" + System.currentTimeMillis());
            if (!fs.isDirectory(reportDir)) {
                fs.mkdirs(reportDir);
            }

            var versionAndEdition = transactor.getVersionAndEdition();
            var classifiers = classifiersFor(versionAndEdition.edition);
            Set<String> dbNames = new TreeSet<>(databaseManagementService.listDatabases());
            String defaultDatabase = config.get(GraphDatabaseSettings.initial_default_database);

            String reportFilePath;
            try (DiagnosticsLiveConnection connection =
                    new EmbeddedDiagnosticsLiveConnection(databaseManagementService, defaultDatabase)) {
                DiagnosticsReportGenerator generator = new DiagnosticsReportGenerator(ctx, config, false);
                reportFilePath = generator.generate(
                        classifiers, reportDir, DiagnosticsReporterProgress.EMPTY, true, dbNames, connection);
            }

            if (reportFilePath == null) {
                result.status = FleetActionResult.Status.failed;
                result.error = ctx.errAsString();
                result.setSerializedOutput(Map.of("logs", ctx.outAsString()));
                return result;
            }
            reportFile = Path.of(reportFilePath).toFile();

            log.info("Diagnostics report generation completed.");

            upload(ctx, payload.uploadUrl(), reportFile, result);

            log.info("Diagnostics report upload completed");
        } catch (Exception e) {
            var redacted = redactUploadUrl(e);
            log.error("Failed to generate diagnostics report", redacted);
            result.status = FleetActionResult.Status.failed;
            result.error = redacted.getMessage();
            result.output = null;
            return result;
        } finally {
            cleanupReport(reportFile, reportDir);
        }

        return result;
    }

    public void upload(
            FleetDiagnosticsExecutionContext ctx, String signedUrl, File fileToUpload, FleetActionResult result)
            throws IOException, URISyntaxException, NoSuchAlgorithmException {
        if (!isValidUploadUrl(signedUrl)) {
            throw new IllegalArgumentException("Invalid upload url");
        }

        var connection = getConnection(signedUrl, fileToUpload);
        var digester = MessageDigest.getInstance("SHA-256");
        try {
            var outputStream = connection.getOutputStream();
            try (var inputStream =
                    new DigestInputStream(new BufferedInputStream(new FileInputStream(fileToUpload)), digester)) {
                inputStream.transferTo(outputStream);
            }

            var responseCode = connection.getResponseCode();

            if (!Helpers.responseOk(responseCode)) {
                var errorStream = connection.getErrorStream();
                if (errorStream != null) {
                    errorStream.transferTo(ctx.getErr());
                }

                userLog.error("Error uploading report: " + ctx.errAsString());
                result.setSerializedError(Map.of("responseCode", responseCode, "logs", ctx.errAsString()));
                result.status = FleetActionResult.Status.failed;
            } else {
                var uploadResponse = connection.getResponseMessage();
                var output = ctx.outAsString() + "\n" + uploadResponse;
                result.setSerializedOutput(
                        Map.of("checksum", HexFormat.of().formatHex(digester.digest()), "logs", output));
                result.status = FleetActionResult.Status.success;
            }
        } finally {
            connection.disconnect();
        }
    }

    private boolean isValidUploadUrl(String uploadUrl) {
        var uploadUrlMatcher = UPLOAD_DESTINATION_PATTERN.matcher(uploadUrl);
        if (!uploadUrlMatcher.matches()) {
            return false;
        }

        var query = uploadUrlMatcher.group("query");
        if (query == null || !query.contains("X-Goog-Signature=") || !query.contains("X-Goog-Credential=")) {
            return false;
        }

        // this is to restrict bucket names to known ones
        var bucket = uploadUrlMatcher.group("bucket");
        var customBucket = System.getenv("FLEET_MANAGEMENT_API_DIAGNOSTICS_UPLOAD_BUCKET");
        if (customBucket == null || customBucket.isBlank()) {
            return ALLOWED_DIAGNOSTICS_UPLOAD_BUCKETS.contains(bucket);
        }
        return customBucket.equals(bucket);
    }

    private static HttpURLConnection getConnection(String signedUrl, File fileToUpload)
            throws URISyntaxException, IOException {
        var fileLength = fileToUpload.length();
        var uploadUrl = new URI(signedUrl);
        var connection = (HttpURLConnection) uploadUrl.toURL().openConnection();
        connection.setFixedLengthStreamingMode(fileLength);
        connection.setRequestProperty("Content-Type", "application/zip");
        connection.setRequestProperty("Content-Length", String.valueOf(fileLength));
        connection.setRequestMethod("PUT");
        connection.setDoOutput(true);
        connection.setConnectTimeout(UPLOAD_CONNECTION_TIMEOUT);
        connection.setReadTimeout(UPLOAD_READ_TIMEOUT);
        connection.connect();
        return connection;
    }

    private void cleanupReport(File reportFile, Path reportDir) {
        if (reportFile != null && reportFile.exists() && !reportFile.delete()) {
            userLog.error("Could not cleanup report: " + reportFile.getAbsolutePath());
        }
        if (reportDir != null) {
            // best-effort: delete() on a directory only succeeds when it is empty
            reportDir.toFile().delete();
        }
    }

    private static Exception redactUploadUrl(Exception e) {
        if (e == null || e.getMessage() == null) {
            return e;
        }
        var matcher = ANY_URL_PATTERN.matcher(e.getMessage());
        var redactedException = new Exception(matcher.replaceAll("<redacted>"));
        redactedException.setStackTrace(e.getStackTrace());
        return redactedException;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record GenerateAndUploadReportActionPayload(String uploadUrl) {}
}
