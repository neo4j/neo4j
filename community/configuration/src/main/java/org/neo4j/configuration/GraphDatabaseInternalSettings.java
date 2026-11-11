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
package org.neo4j.configuration;

import static java.time.Duration.ofDays;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofMinutes;
import static java.time.Duration.ofSeconds;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.neo4j.configuration.GraphDatabaseSettings.default_listen_address;
import static org.neo4j.configuration.SettingConstraints.any;
import static org.neo4j.configuration.SettingConstraints.is;
import static org.neo4j.configuration.SettingConstraints.lessThanOrEqualLong;
import static org.neo4j.configuration.SettingConstraints.max;
import static org.neo4j.configuration.SettingConstraints.min;
import static org.neo4j.configuration.SettingConstraints.range;
import static org.neo4j.configuration.SettingConstraints.resolution;
import static org.neo4j.configuration.SettingConstraints.valueDependency;
import static org.neo4j.configuration.SettingImpl.newBuilder;
import static org.neo4j.configuration.SettingValueParsers.BOOL;
import static org.neo4j.configuration.SettingValueParsers.BYTES;
import static org.neo4j.configuration.SettingValueParsers.CIDR_IP;
import static org.neo4j.configuration.SettingValueParsers.DOUBLE;
import static org.neo4j.configuration.SettingValueParsers.DURATION;
import static org.neo4j.configuration.SettingValueParsers.INT;
import static org.neo4j.configuration.SettingValueParsers.LONG;
import static org.neo4j.configuration.SettingValueParsers.PATH;
import static org.neo4j.configuration.SettingValueParsers.SOCKET_ADDRESS;
import static org.neo4j.configuration.SettingValueParsers.STRING;
import static org.neo4j.configuration.SettingValueParsers.UNSIGNED_BYTE;
import static org.neo4j.configuration.SettingValueParsers.listOf;
import static org.neo4j.configuration.SettingValueParsers.ofEnum;
import static org.neo4j.configuration.SettingValueParsers.setOf;
import static org.neo4j.io.ByteUnit.gibiBytes;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;

import inet.ipaddr.IPAddressString;
import java.nio.file.Path;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.configuration.helpers.SocketAddress;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.logging.FormattedLogFormat;
import org.neo4j.logging.log4j.LogConfig;
import org.neo4j.memory.HeapEstimatorCacheConfig;

@ServiceProvider
public class GraphDatabaseInternalSettings implements SettingsDeclaration {

    // Has no effect at time of writing, but kept to save some work when the next experimental version is introduced.
    @Internal
    @Description("Enable use of experimental Cypher versions.")
    public static final Setting<Boolean> enable_experimental_cypher_versions = newBuilder(
                    "internal.dbms.cypher.enable_experimental_versions", BOOL, false)
            .build();

    // =========================================================================
    // LOAD CSV and apoc.load.json input URI restrictions
    // =========================================================================
    @Internal
    @Description("A list of CIDR-notation IPv4 or IPv6 addresses to block when accessing URLs."
            + "This list is checked when LOAD CSV or apoc.load.json is called.")
    public static final Setting<List<IPAddressString>> cypher_ip_blocklist = newBuilder(
                    "internal.dbms.cypher_ip_blocklist", listOf(CIDR_IP), List.of())
            .build();

    @Internal
    @Description("Path of the databases directory")
    public static final Setting<Path> databases_root_path = newBuilder(
                    "internal.server.directories.databases.root",
                    PATH,
                    Path.of(GraphDatabaseSettings.DEFAULT_DATABASES_ROOT_DIR_NAME))
            .setDependency(GraphDatabaseSettings.data_directory)
            .immutable()
            .build();

    @Internal
    @Description("Enable duplication of user log messages to debug log.")
    public static final Setting<Boolean> duplication_user_messages = newBuilder(
                    "internal.server.logs.user.duplication_to_debug", BOOL, true)
            .immutable()
            .build();

    @Internal
    @Description("Enable markers in debug log.")
    public static final Setting<Boolean> log_markers_enabled = newBuilder(
                    LogConfig.MARKERS_ENABLED_SETTING, BOOL, false)
            .immutable()
            .build();

    @Internal
    @Description("Format of the user log messages written to standard output. "
            + "PLAIN writes text. JSON writes one JSON object per event.")
    public static final Setting<FormattedLogFormat> log_console_format = newBuilder(
                    LogConfig.CONSOLE_FORMAT_SETTING, ofEnum(FormattedLogFormat.class), FormattedLogFormat.PLAIN)
            .immutable()
            .build();

    @Internal
    @Description("Include additional information in deadlock descriptions.")
    public static final Setting<Boolean> lock_manager_verbose_deadlocks = newBuilder(
                    "internal.dbms.lock_manager.verbose_deadlocks", BOOL, true)
            .dynamic()
            .build();

    @Internal
    @Description("Name of the tracer factory to be used. Current implementations are: null, default & verbose.")
    public static final Setting<String> tracer =
            newBuilder("internal.dbms.tracer", STRING, null).build();

    @Internal
    @Description("Print out the effective Neo4j configuration after startup.")
    public static final Setting<Boolean> dump_configuration =
            newBuilder("internal.dbms.report_configuration", BOOL, false).build();

    @Internal
    @Description(
            "Specifies if the consistency checker should stop when number of observed inconsistencies exceed the threshold. "
                    + "If the value is zero, all inconsistencies will be reported")
    public static final Setting<Integer> consistency_checker_fail_fast_threshold = newBuilder(
                    "internal.consistency_checker.fail_fast_threshold", INT, 0)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Trigger the upgrade at the clustering layer")
    public static final Setting<Boolean> use_clustering_upgrade_mechanism = newBuilder(
                    "internal.dbms.use_clustering_upgrade_mechanism", BOOL, true)
            .build();

    @Internal
    @Description("A way for tests to turn off the cluster upgrade mechanism triggered on start to be able "
            + "to verify version before upgrade. RaftUpgraderTaskScheduler.setDebugTimerMode() can be used to "
            + "enable it again when suitable.")
    public static final Setting<Boolean> clustering_upgrade_mechanism_dont_schedule = newBuilder(
                    "internal.dbms.clustering_upgrade_mechanism_dont_schedule", BOOL, false)
            .build();

    public enum CypherRuntime {
        DEFAULT,
        LEGACY,
        INTERPRETED,
        SLOTTED,
        PIPELINED,
        PARALLEL
    }

    @Internal
    @Description("Set this to specify the default runtime for the default language version.")
    public static final Setting<CypherRuntime> cypher_runtime = newBuilder(
                    "internal.cypher.runtime", ofEnum(CypherRuntime.class), CypherRuntime.DEFAULT)
            .build();

    public enum CypherExpressionEngine {
        DEFAULT,
        INTERPRETED,
        COMPILED,
        ONLY_WHEN_HOT
    }

    @Internal
    @Description(
            "This is used for an optimisation in VarExpandCursor. For paths where the length of the path is below this threshold, "
                    + "the `selectionCursor` will be used to check if a relationship is unique in the path. When the threshold is reached a set will be used instead. "
                    + "If the threshold is set to -1 `selectionCursor` will be used no matter the length of the path.")
    public static final Setting<Integer> var_expand_relationship_id_set_threshold = newBuilder(
                    "internal.cypher.var_expand_relationship_id_set_threshold", INT, 128)
            .addConstraint(min(-1))
            .build();

    @Internal
    @Description("Choose the expression engine. The default is to only compile expressions that are hot, if 'COMPILED' "
            + "is chosen all expressions will be compiled directly and if 'INTERPRETED' is chosen expressions will "
            + "never be compiled.")
    public static final Setting<CypherExpressionEngine> cypher_expression_engine = newBuilder(
                    "internal.cypher.expression_engine",
                    ofEnum(CypherExpressionEngine.class),
                    CypherExpressionEngine.DEFAULT)
            .build();

    @Internal
    @Description("The maximum size in bytes of methods generated for compiled expressions")
    public static final Setting<Integer> cypher_expression_compiled_method_limit = newBuilder(
                    "internal.cypher.expression_method_limit", INT, 8000)
            .addConstraint(min(0))
            .addConstraint(max(65535))
            .build();

    @Internal
    @Description("Number of uses before an expression is considered for compilation")
    public static final Setting<Integer> cypher_expression_recompilation_limit = newBuilder(
                    "internal.cypher.expression_recompilation_limit", INT, 10)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Enable tracing of compilation in cypher.")
    public static final Setting<Boolean> cypher_compiler_tracing =
            newBuilder("internal.cypher.compiler_tracing", BOOL, false).build();

    @Internal
    @Description("Large databases might change slowly, and so to prevent queries from never being replanned "
            + "the divergence threshold set by dbms.cypher.statistics_divergence_threshold is configured to "
            + "shrink over time. "
            + "The algorithm used to manage this change is set by internal.cypher.replan_algorithm "
            + "and will cause the threshold to reach the value set here once the time since the previous "
            + "replanning has reached internal.cypher.target_replan_interval. "
            + "Setting this value to higher than the dbms.cypher.statistics_divergence_threshold will cause the "
            + "threshold to not decay over time.")
    public static final Setting<Double> query_statistics_divergence_target = newBuilder(
                    "internal.cypher.statistics_divergence_target", DOUBLE, 0.10)
            .addConstraint(range(0.0, 1.0))
            .build();

    public enum StatefulShortestPlanningMode {
        /**
         * Only plan StatefulShortestPath(Into).
         * <p>
         * Warning: when a selective path pattern is placed between two disconnected patterns, e.g.:
         * <p>
         * MATCH ()-->(x), (y)-->()
         * MATCH p = ANY SHORTEST (x)-->+(y)
         * <p>
         * the planner will produce a CartesianProduct of boundary nodes, followed by a StatefulShortestPath(Into),
         * before solving other patterns. If cardinality of such CartesianProduct is high, you might want to put
         * your selective path pattern into a CALL {} subquery to solve the other patterns first.
         */
        INTO_ONLY,
        /**
         * Plan StatefulShortestPath(All) always, except when both boundary nodes are previously bound, e.g.
         * in MATCH (a), (b) WITH * SKIP 10 MATCH SHORTEST (a) ... (b)`
         */
        ALL_IF_POSSIBLE,
        /**
         * Decide between StatefulShortestPath(All) and StatefulShortestPath(Into) using a heuristic based
         * on the cardinality estimation of the boundary nodes. If both boundary nodes are estimated to
         * yield 1 row (or less), use StatefulShortestPath(Into). Use StatefulShortestPath(All) otherwise.
         */
        CARDINALITY_HEURISTIC
    }

    @Internal
    @Description("The planning strategy for selective path patterns, e.g. `MATCH ANY SHORTEST ...`.")
    public static final Setting<StatefulShortestPlanningMode> stateful_shortest_planning_mode = newBuilder(
                    "internal.cypher.stateful_shortest_planning_mode",
                    ofEnum(StatefulShortestPlanningMode.class),
                    StatefulShortestPlanningMode.CARDINALITY_HEURISTIC)
            .build();

    @Internal
    @Description("Display the planner version in query logs and plan descriptions.")
    public static final Setting<Boolean> display_planner_version =
            newBuilder("internal.cypher.display_planner_version", BOOL, false).build();

    public enum CypherPlannerVersion {
        LATEST, // Alias to the latest version (immediately following this entry)
        // Planner version update: add the latest version here just after LATEST
        V2026_05("2026.05"),
        V2026_04("2026.04"),
        V2026_03("2026.03");

        private final String value;

        // For named versions (e.g. LATEST), whose string value is just the constant's own name.
        CypherPlannerVersion() {
            this.value = name();
        }

        CypherPlannerVersion(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return value;
        }
    }

    @Internal
    @Description("Sets the default Cypher planner version. This can be overridden per-query using the `plannerVersion` "
            + "pre-parser option, which takes precedence over this setting.")
    public static final Setting<CypherPlannerVersion> cypher_planner_version = newBuilder(
                    "internal.cypher.planner_version", ofEnum(CypherPlannerVersion.class), CypherPlannerVersion.LATEST)
            .dynamic()
            .build();

    public enum PlanVarExpandInto {
        /**
         * Plan expandInto using regular cost estimation
         */
        MINIMUM_COST,
        /**
         * Only consider planning an ExpandInto when the source plan has a cardinality estimate of at most 1.
         * This is a heuristic to avoid planning an expensive Cartesian Product followed by an ExpandInto.
         */
        SINGLE_ROW
    }

    @Internal
    @Description("Feature flag to decide when to plan an expandInto.")
    public static final Setting<PlanVarExpandInto> plan_var_expand_into = newBuilder(
                    "internal.cypher.plan_var_expand_into",
                    ofEnum(PlanVarExpandInto.class),
                    PlanVarExpandInto.SINGLE_ROW)
            .build();

    @Internal
    @Description(
            "Feature flag to enable/disable the rewriting of GPM Shortest patterns into legacy findShortest where conversions are possible")
    public static final Setting<Boolean> gpm_shortest_to_legacy_shortest_enabled = newBuilder(
                    "internal.cypher.enable_shortest_to_legacy_shortest", BOOL, true)
            .build();

    public enum ParallelRuntimeConfig {
        NONE,
        LEVERAGEORDER
    }

    @Internal
    @Description("Set this to specify parallel runtime features to enable.")
    public static final Setting<ParallelRuntimeConfig> parallel_runtime_config = newBuilder(
                    "internal.cypher.parallel_runtime_config",
                    ofEnum(ParallelRuntimeConfig.class),
                    ParallelRuntimeConfig.NONE)
            .build();

    @Internal
    @Description("Any quantifier in a selective path pattern above this limit gets removed and instead expressed "
            + "as a predicate. This is done to limit the size of the NFA. Note that for a QPP, the limit "
            + "is divided by the number of relationships in the QPP. As an example, if this limit is "
            + "set to 4, a QPP with 2 relationships and the quantifier {,2} will get rewritten.")
    public static final Setting<Integer> stateful_shortest_planning_rewrite_quantifiers_above = newBuilder(
                    "internal.cypher.stateful_shortest_planning_rewrite_quantifiers_above", INT, 100)
            .build();

    @Internal
    @Description(
            "The threshold when a warning is generated if a label scan is done after a load csv where the label has no index")
    public static final Setting<Long> query_non_indexed_label_warning_threshold = newBuilder(
                    "internal.cypher.non_indexed_label_warning_threshold", LONG, 10000L)
            .build();

    @Internal
    @Description("To improve IDP query planning time, we can restrict the internal planning table size, "
            + "triggering compaction of candidate plans. The smaller the threshold the faster the planning, "
            + "but the higher the risk of sub-optimal plans.")
    public static final Setting<Integer> cypher_idp_solver_table_threshold = newBuilder(
                    "internal.cypher.idp_solver_table_threshold", INT, 128)
            .addConstraint(min(16))
            .build();

    @Internal
    @Description("To improve IDP query planning time, we can restrict the internal planning loop duration, "
            + "triggering more frequent compaction of candidate plans. The smaller the threshold the "
            + "faster the planning, but the higher the risk of sub-optimal plans.")
    public static final Setting<Long> cypher_idp_solver_duration_threshold = newBuilder(
                    "internal.cypher.idp_solver_duration_threshold", LONG, 1000L)
            .addConstraint(min(10L))
            .build();

    @Internal
    @Description("Large databases might change slowly, and to prevent queries from never being replanned "
            + "the divergence threshold set by dbms.cypher.statistics_divergence_threshold is configured to "
            + "shrink over time. The algorithm used to manage this change is set by "
            + "internal.cypher.replan_algorithm and will cause the threshold to reach "
            + "the value set by internal.cypher.statistics_divergence_target once the time since the "
            + "previous replanning has reached the value set here. Setting this value to less than the "
            + "value of dbms.cypher.min_replan_interval will cause the threshold to not decay over time.")
    public static final Setting<Duration> cypher_replan_interval_target = newBuilder(
                    "internal.cypher.target_replan_interval", DURATION, Duration.ofHours(7))
            .build();

    public enum CypherReplanAlgorithm {
        DEFAULT,
        NONE,
        INVERSE,
        EXPONENTIAL
    }

    @Internal
    @Description("Large databases might change slowly, and to prevent queries from never being replanned "
            + "the divergence threshold set by dbms.cypher.statistics_divergence_threshold is configured to "
            + "shrink over time using the algorithm set here. This will cause the threshold to reach "
            + "the value set by internal.cypher.statistics_divergence_target once the time since the "
            + "previous replanning has reached the value set in internal.cypher.target_replan_interval. "
            + "Setting the algorithm to 'none' will cause the threshold to not decay over time.")
    public static final Setting<CypherReplanAlgorithm> cypher_replan_algorithm = newBuilder(
                    "internal.cypher.replan_algorithm",
                    ofEnum(CypherReplanAlgorithm.class),
                    CypherReplanAlgorithm.DEFAULT)
            .build();

    @Internal
    @Description("Set this to enable using label/relationship type scans to solve queries that use dynamic labels.")
    public static final Setting<Boolean> cypher_enable_dynamic_label_scan =
            newBuilder("internal.cypher.enable_dynamic_label_scan", BOOL, true).build();

    @Internal
    @Description("Set this to enable using indexes to solve queries that use dynamic labels.")
    public static final Setting<Boolean> cypher_enable_dynamic_label_index_use = newBuilder(
                    "internal.cypher.enable_dynamic_label_index_use", BOOL, true)
            .build();

    @Internal
    @Description("Set this to enable using non-fused pipelined MERGE.")
    public static final Setting<Boolean> cypher_enable_non_fused_merge =
            newBuilder("internal.cypher.enable_non_fused_merge", BOOL, true).build();

    @Internal
    @Description("Set this to enable the use of local callables.")
    public static final Setting<Boolean> cypher_enable_local_callables =
            newBuilder("internal.cypher.enable_local_callables", BOOL, false).build();

    @Internal
    @Description("Set this to enable the use of the COMBINE clause in Cypher SEARCH clauses.")
    public static final Setting<Boolean> cypher_combine_search_enabled =
            newBuilder("internal.cypher.combine_search_enabled", BOOL, false).build();

    @Internal
    @Description("Set this to enable the use of the SCOPE queries.")
    public static final Setting<Boolean> cypher_enable_scope_queries =
            newBuilder("internal.cypher.enable_scope_queries", BOOL, false).build();

    @Internal
    @Description("Enable parsing of obfuscated literals")
    public static final Setting<Boolean> cypher_enable_parsing_of_obfuscated_literals = newBuilder(
                    "internal.cypher.enable_parsing_of_obfuscated_literals", BOOL, false)
            .build();

    @Internal
    @Description("Disable type checking in semantic analysis")
    public static final Setting<Boolean> cypher_disable_type_checking = newBuilder(
                    "internal.cypher.disable_type_checking_in_semantic_analysis", BOOL, false)
            .build();

    @Internal
    @Description("Set this to enable monitors in the Cypher runtime.")
    public static final Setting<Boolean> cypher_enable_runtime_monitors =
            newBuilder("internal.cypher.enable_runtime_monitors", BOOL, false).build();

    @Internal
    @Description("Set this to enable tracer monitors in the Cypher query caches.")
    public static final Setting<Boolean> cypher_enable_query_cache_monitors = newBuilder(
                    "internal.cypher.enable_query_cache_monitors", BOOL, false)
            .build();

    @Internal
    @Description(
            "By default, the query log is disabled for property shards. This means that no internal queries will be logged in the query log. "
                    + "If this setting is set to true, the query log will be enabled for internal shard queries.")
    public static final Setting<Boolean> shard_query_log_enabled = newBuilder(
                    "internal.dbms.sharded_property_database.shard_query_log_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Enable tracing of pipelined runtime scheduler.")
    public static final Setting<Boolean> enable_pipelined_runtime_trace = newBuilder(
                    "internal.cypher.pipelined.enable_runtime_trace", BOOL, false)
            .build();

    @Internal
    @Description("Path to the pipelined runtime scheduler trace. If 'stdOut' and tracing is on, will print to std out.")
    public static final Setting<Path> pipelined_scheduler_trace_filename = newBuilder(
                    "internal.cypher.pipelined.runtime_trace_path", PATH, Path.of("stdOut"))
            .setDependency(GraphDatabaseSettings.neo4j_home)
            .immutable()
            .build();

    @Internal
    @Description("The preset for deciding the size of batches in the pipelined runtime."
            + "The default value uses the two settings `internal.cypher.pipelined.batch_size_small` "
            + "and `internal.cypher.pipelined.batch_size_big` to decide the batch size based on "
            + "the maximum number of intermediate rows estimated at query planning time.")
    public static final Setting<CypherPipelinedBatchSizePreset> cypher_pipelined_batch_size_preset = newBuilder(
                    "internal.cypher.pipelined.batch_size_preset",
                    ofEnum(CypherPipelinedBatchSizePreset.class),
                    CypherPipelinedBatchSizePreset.DEFAULT)
            .dynamic()
            .build();

    public enum CypherPipelinedBatchSizePreset {
        DEFAULT,
        DISABLED,
        SMALL,
        MEDIUM,
        LARGE,
        CUSTOM
    }

    @Internal
    @Description("The size of batches in the pipelined runtime for queries which work with few rows.")
    public static final Setting<Integer> cypher_pipelined_batch_size_small = newBuilder(
                    "internal.cypher.pipelined.batch_size_small", INT, 128)
            .addConstraint(min(1))
            .dynamic()
            .build();

    @Internal
    @Description("The size of batches in the pipelined runtime for queries which work with many rows.")
    public static final Setting<Integer> cypher_pipelined_batch_size_big = newBuilder(
                    "internal.cypher.pipelined.batch_size_big", INT, 1024)
            .addConstraint(min(1))
            .dynamic()
            .build();

    @Internal
    @Description("Decides how batches are allowed to be reused in pipelined and parallel runtime.")
    public static final Setting<CypherPipelinedBatchReuse> cypher_pipelined_batch_reuse = newBuilder(
                    "internal.cypher.pipelined.batch_reuse",
                    ofEnum(CypherPipelinedBatchReuse.class),
                    CypherPipelinedBatchReuse.DEFAULT)
            .dynamic()
            .build();

    public enum CypherPipelinedBatchReuse {
        DEFAULT,
        DISABLED,
        PACK,
        FULL
    }

    @Internal
    @Description("The batch scheduler used by deadlock prevention scheduling in a query with a "
            + "`CALL () { ... } IN CONCURRENT TRANSACTIONS` clause when `DISJOINT BY` batching applies. "
            + "`GREEDY` fills batches first-fit. "
            + "`AFFINITY` matches rows to batches with compatible dependency sets, trading some batch fill "
            + "for fewer dependencies between batches. "
            + "`PARKING` holds conflicting rows outside batches until their blockers complete, so that "
            + "dispatched batches are conflict-free by construction. "
            + "When set to `DEFAULT`, the current product default is used (currently `GREEDY`). "
            + "This setting is only used when no `transactionBatchScheduler` query option is specified.")
    public static final Setting<CypherTransactionsBatchScheduler> cypher_transactions_subquery_batch_scheduler =
            newBuilder(
                            "internal.cypher.transactions.subquery_batch_scheduler",
                            ofEnum(CypherTransactionsBatchScheduler.class),
                            CypherTransactionsBatchScheduler.DEFAULT)
                    .build();

    public enum CypherTransactionsBatchScheduler {
        DEFAULT,
        GREEDY,
        AFFINITY,
        PARKING
    }

    @Internal
    @Description("Maximum number of batch slots in formation for deadlock prevention scheduling in a query "
            + "with a `CALL () { ... } IN CONCURRENT TRANSACTIONS` clause when `DISJOINT BY` batching applies. "
            + "0 derives the value from the transaction concurrency (concurrency * 2, rounded up to a "
            + "multiple of 64). Non-zero values are rounded up to a multiple of 64. "
            + "Larger values increase the scheduler's CPU and memory cost per row.")
    public static final Setting<Integer> cypher_transactions_subquery_max_batches_in_formation = newBuilder(
                    "internal.cypher.transactions.subquery_max_batches_in_formation", INT, 0)
            .addConstraint(range(0, 65472))
            .build();

    @Internal
    @Description("Maximum number of rows the `PARKING` batch scheduler may hold outside batches while their "
            + "blocking batches complete, per query. When the budget is full, input consumption is throttled "
            + "until completions release reservations. 0 derives the value from the formation window "
            + "(a quarter of max batches in formation * batch size). "
            + "Only used by the `PARKING` scheduler of `internal.cypher.transactions.subquery_batch_scheduler`.")
    public static final Setting<Integer> cypher_transactions_subquery_parking_budget_rows = newBuilder(
                    "internal.cypher.transactions.subquery_parking_budget_rows", INT, 0)
            .addConstraint(range(0, 1 << 20))
            .build();

    @Internal
    @Description(
            "The threshold of the LIMIT of a Top operator (planned with ORDER BY + LIMIT) to change the memory tracking "
                    + "strategy. If the LIMIT is less than or equal to the threshold, a more precise memory tracking strategy is used."
                    + "If it is above the threshold, a more approximate estimation strategy is used. "
                    + "NOTE: This setting is dynamic, but changing it will not affect already running queries. "
                    + "Setting this to zero will disable precise memory tracking, and apply the same approximate strategy as prior to "
                    + "the introduction of this setting.")
    public static final Setting<Long> cypher_pipelined_memory_top_operator_memory_tracking_strategy_threshold =
            newBuilder("internal.cypher.pipelined.memory.top_operator_memory_tracking_strategy_threshold", LONG, 10000L)
                    .dynamic()
                    .build();

    @Internal
    @Description(
            "Maximum number of queries that the Cypher worker threads for the parallel runtime will start working on concurrently. "
                    + "If set to 0, a default value of `server.cypher.parallel.worker_limit` will be chosen.")
    public static final Setting<Integer> cypher_max_active_queries_count = newBuilder(
                    "internal.cypher.max_number_of_active_queries", INT, 0)
            .addConstraint(min(0))
            .dynamic()
            .build();

    @Internal
    @Description(
            "Maximum number of cached thread execution contexts per query used by Cypher workers for the parallel runtime. If set to 0, a default value that is"
                    + " a multiple of `server.cypher.parallel.worker_limit` will be chosen. If not 0, it will be round up to minimum `server.cypher.parallel.worker_limit`,"
                    + " and round down to the nearest multiple of `server.cypher.parallel.worker_limit`. The default value should be good enough for most use cases, "
                    + " but it can be tweaked based on the workload as a trade-off between performance and available memory.")
    public static final Setting<Integer> cypher_max_cached_worker_resources_count = newBuilder(
                    "internal.cypher.max_number_of_cached_worker_resources", INT, 0)
            .build();

    @Internal
    @Description("Configures the time interval between Cypher query monitor checks. Determines how often "
            + "monitor thread will check the query queue of the parallel runtime for timeouts. "
            + "A duration of zero disables query monitor checks.")
    public static final Setting<Duration> cypher_query_monitor_check_interval = newBuilder(
                    "internal.cypher.query_monitor_check_interval", DURATION, ofSeconds(5))
            .dynamic()
            .build();

    @Internal
    @Description(
            "Configures the timeout before queries that have ended (finished successfully, been cancelled or failed), "
                    + "but where the client is still waiting for cleanup to complete, are forcefully removed.")
    public static final Setting<Duration> cypher_query_pending_release_timeout = newBuilder(
                    "internal.cypher.query_pending_release_timeout", DURATION, ofSeconds(30))
            .dynamic()
            .build();

    @Internal
    @Description(
            "Enable or disable the parallel runtime. The parallel runtime is an experimental feature and is disabled by default.")
    public static final Setting<CypherParallelRuntimeSupport> cypher_parallel_runtime_support = newBuilder(
                    "internal.cypher.parallel_runtime_support",
                    ofEnum(CypherParallelRuntimeSupport.class),
                    CypherParallelRuntimeSupport.ALL)
            .dynamic()
            .build();

    public enum CypherParallelRuntimeSupport {
        DISABLED,
        ALL,
        EXPERIMENTAL
    }

    @Internal
    @Description("Track memory allocations for queries executed with the parallel runtime")
    public static final Setting<Boolean> enable_parallel_runtime_memory_tracking = newBuilder(
                    "internal.cypher.enable_parallel_runtime_memory_tracking", BOOL, true)
            .build();

    @Internal
    @Description(
            "The worker management determines how the Cypher parallel runtime will distribute query execution work between multiple threads.")
    public static final Setting<CypherWorkerManagement> cypher_worker_management = newBuilder(
                    "internal.cypher.worker_management",
                    ofEnum(CypherWorkerManagement.class),
                    CypherWorkerManagement.DEFAULT)
            .build();

    public enum CypherWorkerManagement {
        DEFAULT,
        THREAD_POOL
    }

    @Internal
    @Description("If set to true we can force source code generation by appending debug=generate_java_source to query")
    public static final Setting<Boolean> cypher_allow_source_generation = newBuilder(
                    "internal.cypher.pipelined.allow_source_generation", BOOL, false)
            .build();

    @Internal
    @Description("If set to true we support CALL {...} IN TRANSACTIONS ON ERROR RETRY with pipelined runtime. "
            + "If set to false we will fall back to using slotted runtime instead.")
    public static final Setting<Boolean> cypher_pipelined_subquery_transaction_retry_enabled = newBuilder(
                    "internal.cypher.pipelined.subquery_transaction_retry_enabled", BOOL, true)
            .build();

    @Internal
    @Description(
            "For compiled execution, specialized code is generated and then executed. "
                    + "More optimizations such as operator fusion may apply. "
                    + "Operator fusion means that multiple operators such as for example "
                    + "AllNodesScan -> Filter -> ProduceResult can be compiled into a single specialized operator. "
                    + "This setting only applies to the pipelined and parallel runtime. "
                    + "Allowed values are \"default\" (the default, use compiled when applicable), \"compiled\" and \"interpreted\".")
    public static final Setting<CypherOperatorEngine> cypher_operator_engine = newBuilder(
                    "internal.cypher.pipelined.operator_engine",
                    ofEnum(CypherOperatorEngine.class),
                    CypherOperatorEngine.DEFAULT)
            .build();

    public enum CypherOperatorEngine {
        DEFAULT,
        COMPILED,
        INTERPRETED
    }

    @Internal
    @Description("The page prefetch strategy of the pipelined runtime. "
            + "When set to `NONE`, store pages are not prefetched. "
            + "When set to `AUTO`, the runtime prefetches the record page of each entity ahead of the operators that read it. "
            + "When set to `DEFAULT`, the current default is used (currently `NONE`). "
            + "Can be overridden per query with the `pagePrefetchStrategy` pre-parser option.")
    public static final Setting<CypherPagePrefetchStrategy> cypher_pipelined_page_prefetch_strategy = newBuilder(
                    "internal.cypher.pipelined.page_prefetch_strategy",
                    ofEnum(CypherPagePrefetchStrategy.class),
                    CypherPagePrefetchStrategy.DEFAULT)
            .dynamic()
            .build();

    public enum CypherPagePrefetchStrategy {
        DEFAULT,
        NONE,
        AUTO
    }

    @Internal
    @Description("The maximum size in bytes of methods generated for fused operators")
    public static final Setting<Integer> cypher_operator_compiled_method_limit = newBuilder(
                    "internal.cypher.pipelined.method_limit", INT, 65535)
            .addConstraint(min(0))
            .addConstraint(max(65535))
            .build();

    public enum CypherPipelinedInterpretedPipesFallback {
        DISABLED,
        DEFAULT,
        ALL,
        WHITELISTED_PLANS_ONLY
    }

    @Internal
    @Description(
            "Use interpreted pipes as a fallback for operators that do not have a specialized implementation in the pipelined runtime. "
                    + "Allowed values are \"disabled\", \"default\" (the default, use whitelisted_plans_only when applicable), \"whitelisted_plans_only\" "
                    + "and \"all\" (experimental). "
                    + "The default is to enable the use of a subset of whitelisted operators that are known to be supported, whereas \"all\" is an "
                    + "experimental option that enables the fallback to be used for all possible operators that are not known to be internal.")
    public static final Setting<CypherPipelinedInterpretedPipesFallback> cypher_pipelined_interpreted_pipes_fallback =
            newBuilder(
                            "internal.cypher.pipelined_interpreted_pipes_fallback",
                            ofEnum(CypherPipelinedInterpretedPipesFallback.class),
                            CypherPipelinedInterpretedPipesFallback.DEFAULT)
                    .build();

    @Internal
    @Description(
            "The maximum number of operator fusions over pipelines (i.e. where an operator that would normally be considered pipeline-breaking, "
                    + "e.g. expand), that is considered before a pipeline break is forced.")
    public static final Setting<Integer> cypher_pipelined_operator_fusion_over_pipeline_limit = newBuilder(
                    "internal.cypher.pipelined.operator_fusion_over_pipeline_limit", INT, 8)
            .build();

    @Internal
    @Description("The minimum number of operators to consider for fusion. If the number of fuseable operators "
            + "in a pipeline is less than this value no fusion will be attempted.")
    public static final Setting<Integer> cypher_pipelined_operator_fusion_lower_limit = newBuilder(
                    "internal.cypher.pipelined.operator_fusion_lower_limit", INT, 2)
            .build();

    @Internal
    @Description("Enable fallback to updateStrategy=alwaysEager for LP eager analyzer")
    public static final Setting<Boolean> cypher_lp_eager_analysis_fallback_enabled = newBuilder(
                    "internal.cypher.lp_eager_analysis_fallback_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Enables extra SemanticFeature:s during cypher semantic checking")
    public static final Setting<Set<String>> cypher_enable_extra_semantic_features = newBuilder(
                    "internal.cypher.enable_extra_semantic_features", setOf(STRING), Set.of())
            .build();

    @Internal
    @Description("Enable freeing memory of unused columns during Cypher query execution")
    public static final Setting<Boolean> cypher_free_memory_of_unused_columns = newBuilder(
                    "internal.cypher.free_memory_of_unused_columns", BOOL, true)
            .build();

    @Internal
    @Description("Warn if aggregation encounters and skips a NULL value. Part of GQL but annoying and not very useful.")
    public static final Setting<Boolean> cypher_warn_on_aggregation_skip_null = newBuilder(
                    "internal.cypher.warn_on_aggregation_skip_null", BOOL, false)
            .build();

    @Internal
    @Description("Max number of recent queries to collect in the data collector module. Will round down to the"
            + " nearest power of two. The default number (8192 query invocations) "
            + " was chosen as a trade-off between getting a useful amount of queries, and not"
            + " wasting too much heap. Even with a buffer full of unique queries, the estimated"
            + " footprint lies in tens of MBs. If the buffer is full of cached queries, the"
            + " retained size was measured to 265 kB. Setting this to 0 will disable data collection"
            + " of queries completely.")
    public static final Setting<Integer> data_collector_max_recent_query_count = newBuilder(
                    "internal.datacollector.max_recent_query_count", INT, 8192)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Sets the upper limit for how much of the query text that will be retained by the query collector."
            + " For queries longer than the limit, only a prefix of size limit will be retained by the collector."
            + " Lowering this value will reduce the memory footprint of collected query invocations under loads with"
            + " many queries with long query texts, which could occur for generated queries. The downside is that"
            + " on retrieving queries by `db.stats.retrieve`, queries longer than this max size would be returned"
            + " incomplete. Setting this to 0 will completely drop query texts from the collected queries.")
    public static final Setting<Integer> data_collector_max_query_text_size = newBuilder(
                    "internal.datacollector.max_query_text_size", INT, 10000)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Enable or disable the ability to create and drop databases.")
    public static final Setting<Boolean> block_create_drop_database =
            newBuilder("internal.dbms.block_create_drop_database", BOOL, false).build();

    @Internal
    @Description("Enable or disable the ability to start and stop databases.")
    public static final Setting<Boolean> block_start_stop_database =
            newBuilder("internal.dbms.block_start_stop_database", BOOL, false).build();

    @Internal
    @Description(
            "Enable or disable the ability to alter databases. This excludes SET DEFAULT LANGUAGE, which is always allowed (RBAC permitting).")
    public static final Setting<Boolean> block_alter_database =
            newBuilder("internal.dbms.block_alter_database", BOOL, false).build();

    @Internal
    @Description("Enable or disable the ability to alter the current user.")
    public static final Setting<Boolean> block_alter_current_user =
            newBuilder("internal.dbms.block_alter_current_user", BOOL, false).build();

    @Internal
    @Description("Enable or disable the ability to use remote aliases.")
    public static final Setting<Boolean> block_remote_alias =
            newBuilder("internal.dbms.block_remote_alias", BOOL, false).build();

    @Internal
    @Description("Enable or disable the ability to perform server management.")
    public static final Setting<Boolean> block_server_management =
            newBuilder("internal.dbms.block_server_management", BOOL, false).build();

    @Internal
    @Description("Enable or disable the ability to execute the `dbms.upgrade` procedure.")
    @Deprecated(since = "5.9.0")
    public static final Setting<Boolean> block_upgrade_procedures =
            newBuilder("internal.dbms.upgrade_restriction_enabled", BOOL, false).build();

    @Internal
    @Description("Configure if the database should create the default admin user.")
    public static final Setting<Boolean> create_default_user =
            newBuilder("internal.dbms.create_default_user", BOOL, true).build();

    @Internal
    @Description(
            "The maximum amount of time to wait for the database to become available, when starting a new transaction.")
    public static final Setting<Duration> transaction_start_timeout = newBuilder(
                    "internal.dbms.transaction_start_timeout", DURATION, ofSeconds(1))
            .build();

    @Internal
    @Description("Location of the database scripts directory.")
    public static final Setting<Path> scripts_dir = newBuilder(
                    "internal.server.directories.scripts", PATH, Path.of("scripts"))
            .setDependency(GraphDatabaseSettings.neo4j_home)
            .immutable()
            .build();

    @Internal
    @Description("Name of file containing commands to be run during initialization of the system database. "
            + "The file should exists in the scripts directory in neo4j home directory."
            + "Initialization queries are run in the query language version defined in `db.query.default_language`.")
    public static final Setting<Path> system_init_file = newBuilder("internal.dbms.init_file", PATH, null)
            .immutable()
            .setDependency(scripts_dir)
            .build();

    @Internal
    @Description("Maximum time to wait for active transaction completion when rotating counts store")
    public static final Setting<Duration> counts_store_rotation_timeout = newBuilder(
                    "internal.dbms.counts_store_rotation_timeout", DURATION, ofMinutes(10))
            .build();

    @Internal
    @Description(
            "Set the maximum number of threads that can concurrently be used to sample indexes. Zero means unrestricted.")
    public static final Setting<Integer> index_sampling_parallelism = newBuilder(
                    "internal.dbms.index_sampling.parallelism", INT, 4)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Set the maximum number of concurrent index populations across system. "
            + "This also limit the number of threads used to scan store. "
            + "Note that multiple indexes can be populated by a single index population if they were created in the same transaction. "
            + "Zero means unrestricted. ")
    public static final Setting<Integer> index_population_parallelism = newBuilder(
                    "internal.dbms.index_population.parallelism", INT, 2)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Set the number of threads used for each index population job. "
            + "Those threads execute individual subtasks provided by index population main threads, see internal.dbms.index_population.parallelism."
            + "Zero means one thread per cpu core. "
            + "Thus the maximum total number of index worker threads in the system is "
            + "internal.dbms.index_population.workers * internal.dbms.index_population.parallelism.")
    public static final Setting<Integer> index_population_workers = newBuilder(
                    "internal.dbms.index_population.workers",
                    INT,
                    Integer.max(1, Runtime.getRuntime().availableProcessors() / 4))
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Set the frequency and offset for reporting index usage statistics.")
    public static final Setting<Duration> index_usage_report_frequency = newBuilder(
                    "internal.dbms.index.usage_report_frequency", DURATION, ofSeconds(10))
            .addConstraint(resolution(ChronoUnit.SECONDS))
            .build();

    @Internal
    @Description("Set the frequency and offset for reporting the total index sizes. Zero means disabled.")
    public static final Setting<Duration> index_total_size_report_frequency = newBuilder(
                    "internal.dbms.index.total_size_report_frequency", DURATION, ofMinutes(10))
            .addConstraint(resolution(ChronoUnit.SECONDS))
            .build();

    @Internal
    @Description(
            "If sent in index-provider in index create should be respected. Only for tests, latest should always be used")
    public static final Setting<Boolean> always_use_latest_index_provider = newBuilder(
                    "internal.dbms.index.always_use_latest_index_provider", BOOL, true)
            .build();

    @Internal
    @Description("If `true`, Neo4j will abort recovery if any errors are encountered in the logical log. Setting "
            + "this to `false` will allow Neo4j to restore as much as possible from the corrupted log files and ignore "
            + "the rest, but, the integrity of the database might be compromised.")
    public static final Setting<Boolean> fail_on_corrupted_log_files = newBuilder(
                    "internal.dbms.tx_log.fail_on_corrupted_log_files", BOOL, true)
            .build();

    @Internal
    @Description("If `true`, Neo4j will ignore any corrupt schema or tokens during recovery and startup")
    public static final Setting<Boolean> ignore_corrupt_schema =
            newBuilder("internal.dbms.ignore_corrupt_schema", BOOL, false).build();

    @Internal
    @Description("Specifies if engine should run cypher query based on a snapshot of accessed data. "
            + "Query will be restarted in case if concurrent modification of data will be detected. "
            + "This is not supported on a SPD database.")
    public static final Setting<Boolean> snapshot_query =
            newBuilder("internal.dbms.query.snapshot", BOOL, false).build();

    @Internal
    @Description(
            "Specifies number or retries that query engine will do to execute query based on stable accessed data snapshot before giving up.")
    public static final Setting<Integer> snapshot_query_retries = newBuilder(
                    "internal.dbms.query.snapshot.retries", INT, 5)
            .addConstraint(range(1, Integer.MAX_VALUE))
            .build();

    @Internal
    @Description(
            "Specifies number or retries that system database will try to execute system db query based on stable accessed snapshot before giving up.")
    public static final Setting<Integer> system_snapshot_query_retries = newBuilder(
                    "internal.dbms.system.query.snapshot.retries", INT, 100)
            .addConstraint(range(1, Integer.MAX_VALUE))
            .build();

    @Internal
    @Description("Cypher keeps a cache of the conversion from logical plans to execution plans. "
            + "This cache is mainly meant to avoid generating code multiple times if different queries use the same logical plan. "
            + "Items are only evicted from the cache when all query caches are cleared, e.g. by calling `db.clearQueryCaches()`. "
            + "The cache is allowed to grow up to this size. "
            + "If the size is set to -1 (default), it will use the size configured for the query cache, that is `server.db.query_cache_size`"
            + "Setting the size to 0 means disabling this cache.")
    public static final Setting<Integer> query_execution_plan_cache_size = newBuilder(
                    "internal.dbms.query_execution_plan_cache_size", INT, -1)
            .addConstraint(min(-1))
            .build();

    /**
     * Block size properties values depends from selected record format.
     * We can't figured out record format until it will be selected by corresponding edition.
     * As soon as we will figure it out properties will be re-evaluated and overwritten, except cases of user
     * defined value.
     */
    @Internal
    @Description("Specifies the block size for storing strings. This parameter is only honored when the store is "
            + "created, otherwise it is ignored. "
            + "Note that each character in a string occupies two bytes, meaning that e.g a block size of 120 will hold "
            + "a 60 character long string before overflowing into a second block. "
            + "Also note that each block carries a ~10B of overhead so record size on disk will be slightly larger "
            + "than the configured block size")
    public static final Setting<Integer> string_block_size = newBuilder("internal.dbms.block_size.strings", INT, 0)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Specifies the block size for storing arrays. This parameter is only honored when the store is "
            + "created, otherwise it is ignored. "
            + "Also note that each block carries a ~10B of overhead so record size on disk will be slightly larger "
            + "than the configured block size")
    public static final Setting<Integer> array_block_size = newBuilder(
                    "internal.dbms.block_size.array_properties", INT, 0)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Specifies the block size for storing labels exceeding in-lined space in node record. "
            + "This parameter is only honored when the store is created, otherwise it is ignored. "
            + "Also note that each block carries a ~10B of overhead so record size on disk will be slightly larger "
            + "than the configured block size")
    public static final Setting<Integer> label_block_size = newBuilder("internal.dbms.block_size.labels", INT, 0)
            .addConstraint(min(0))
            .build();

    @Internal
    @Description("Enable disable the GC stall monitor.")
    public static final Setting<Boolean> vm_pause_monitor_enabled =
            newBuilder("internal.vm_pause_monitor.enabled", BOOL, true).build();

    @Internal
    @Description("VM pause monitor measurement duration")
    public static final Setting<Duration> vm_pause_monitor_measurement_duration = newBuilder(
                    "internal.vm_pause_monitor.measurement_duration", DURATION, ofMillis(200))
            .build();

    @Internal
    @Description("Alert threshold for total pause time during one VM pause monitor measurement")
    public static final Setting<Duration> vm_pause_monitor_stall_alert_threshold = newBuilder(
                    "internal.vm_pause_monitor.stall_alert_threshold", DURATION, ofMillis(200))
            .build();

    @Internal
    @Description("Create a heap dump just before the end of each query execution. "
            + "The heap dump will be placed in log directory and the file name will contain the query id, to be correlated with an entry in the query log. "
            + "Only live objects will be included to minimize the file size. ")
    public static final Setting<Boolean> log_queries_heap_dump_enabled = newBuilder(
                    "internal.dbms.logs.query.heap_dump_enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Enables or disables logging of deprecation notifications to the structured query log.")
    public static final Setting<Boolean> log_queries_deprecation_notifications = newBuilder(
                    "internal.dbms.logs.query.deprecation_notifications.enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Default for whether the literals of the queries in the (JSON) query log are obfuscated when the "
            + "log is collected by 'neo4j-admin server report'. The report command's '--obfuscate-query-log' "
            + "option overrides this default for a single run.")
    public static final Setting<Boolean> log_queries_obfuscation_in_report_enabled = newBuilder(
                    "internal.dbms.logs.query.obfuscation_in_report_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Error codes that are considered unexpected during query execution.")
    public static final Setting<Set<String>> log_queries_unexpected_codes = newBuilder(
                    "internal.dbms.logs.query.unexpected.codes", setOf(STRING), Set.of("50N00"))
            .dynamic()
            .build();

    @Internal
    @Description("A set of classes that are excluded from unexpected errors.")
    public static final Setting<Set<String>> log_queries_unexpected_ignored_classes = newBuilder(
                    "internal.dbms.logs.query.unexpected.ignored_classes",
                    setOf(STRING),
                    Set.of(
                            // These exceptions have code 50N00, but are not unexpected (in this context at least).
                            "org.neo4j.exceptions.EntityNotFoundException",
                            "org.neo4j.internal.kernel.api.exceptions.EntityNotFoundException",
                            "org.neo4j.graphdb.TransactionFailureException",
                            "org.neo4j.internal.kernel.api.exceptions.TransactionFailureException",
                            "com.neo4j.aura.AuraTransactionListener$ExceedLimitException"))
            .dynamic()
            .build();

    @Internal
    @Description("Specifies number of operations that batch inserter will try to group into one batch before "
            + "flushing data into underlying storage.")
    public static final Setting<Integer> batch_inserter_batch_size =
            newBuilder("internal.tools.batch_inserter.batch_size", INT, 10000).build();

    @Internal
    @Description("Location of the auth store repository directory")
    public static final Setting<Path> auth_store_directory = newBuilder(
                    "internal.server.directories.auth", PATH, Path.of("dbms"))
            .immutable()
            .setDependency(GraphDatabaseSettings.data_directory)
            .build();

    @Internal
    @Description("Quiet period for netty shutdown as a duration.")
    public static final Setting<Duration> netty_server_shutdown_quiet_period = newBuilder(
                    "internal.dbms.bolt.netty_server_shutdown_quiet_period_duration", DURATION, Duration.ofSeconds(5))
            .build();

    @Internal
    @Description("Timeout for netty shutdown")
    public static final Setting<Duration> netty_server_shutdown_timeout = newBuilder(
                    "internal.dbms.bolt.netty_server_shutdown_timeout", DURATION, ofSeconds(15))
            .build();

    @Internal
    @Description("Create an archive of an index before re-creating it if failing to load on startup.")
    public static final Setting<Boolean> archive_failed_index =
            newBuilder("internal.dbms.index.archive_failed", BOOL, false).build();

    @Internal
    @Description("Forces smaller ID cache, in order to preserve memory.")
    public static final Setting<Boolean> force_small_id_cache = newBuilder(
                    "internal.dbms.force_small_id_cache", BOOL, Boolean.FALSE)
            .build();

    @Internal
    @Description("Perform some data consistency checks on transaction apply")
    public static final Setting<Boolean> consistency_check_on_apply = newBuilder(
                    "internal.dbms.storage.consistency_check_on_apply", BOOL, Boolean.FALSE)
            .build();

    @Internal
    @Description(
            "Enables trace logging for the internal driver, it will appear as debug level\n"
                    + "This will only log if the log level of the server and routing_driver_logging_level is set to debug as well.")
    public static final Setting<Boolean> routing_driver_trace_logging_enabled = newBuilder(
                    "internal.dbms.routing.driver.trace_logging_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Time interval of inactivity after which a driver will be closed.")
    public static final Setting<Duration> routing_driver_idle_timeout = newBuilder(
                    "internal.dbms.routing.driver.timeout", DURATION, ofMinutes(1))
            .build();

    @Internal
    @Description("Time interval between driver idleness check.")
    public static final Setting<Duration> routing_driver_idle_check_interval = newBuilder(
                    "internal.dbms.routing.driver.idle_check_interval", DURATION, ofMinutes(1))
            .build();

    @Internal
    @Description(
            "Number of event loops used by drivers. Event loops are shared between drivers, so this is the total number of event loops created.\n"
                    + " Defaults to the number of available processors.")
    public static final Setting<Integer> routing_driver_event_loop_count = newBuilder(
                    "internal.dbms.routing.driver.event_loop_count",
                    INT,
                    Runtime.getRuntime().availableProcessors())
            .build();

    @Internal
    @Description("Enables logging of leaked driver session")
    public static final Setting<Boolean> routing_driver_log_leaked_sessions = newBuilder(
                    "internal.dbms.routing.driver.logging.leaked_sessions", BOOL, false)
            .build();

    @Internal
    @Description("Specifies the time after which a transaction marked for termination is logged as potentially leaked. "
            + "A value of zero disables the check.")
    public static final Setting<Duration> transaction_termination_timeout = newBuilder(
                    "internal.db.transaction.termination_timeout", DURATION, Duration.ofMinutes(5))
            .dynamic()
            .build();

    @Description("Specifies at which file size the checkpoint log will auto-rotate. Minimum accepted value is 1 KiB. ")
    @Internal
    public static final Setting<Long> checkpoint_logical_log_rotation_threshold = newBuilder(
                    "internal.db.checkpoint_log.rotation.size", BYTES, mebiBytes(1))
            .addConstraint(min(kibiBytes(1)))
            .build();

    @Description("Number of checkpoint logs files to keep.")
    @Internal
    public static final Setting<Integer> checkpoint_logical_log_keep_threshold = newBuilder(
                    "internal.db.checkpoint_log.rotation.keep.files", INT, 3)
            .addConstraint(range(2, 100))
            .build();

    @Internal
    @Description(
            "Whether or not to dump system and database diagnostics. This takes a non-negligible amount of time to do and therefore "
                    + "test databases can disable this to reduce startup times")
    public static final Setting<Boolean> dump_diagnostics =
            newBuilder("internal.dbms.dump_diagnostics", BOOL, Boolean.TRUE).build();

    // === SETTINGS FROM FEATURE TOGGLES ===

    @Internal
    @Description(
            "Whether or not to split diagnostics messages into multiple logged messages. Can be useful if there is a log message length limitation, as the diagnostics can be very long")
    public static final Setting<Boolean> split_diagnostics =
            newBuilder("internal.dbms.split_diagnostics", BOOL, Boolean.TRUE).build();

    @Internal
    @Description("Validate if transaction statements are properly closed")
    public static final Setting<Boolean> track_tx_statement_close = newBuilder(
                    "internal.dbms.debug.track_tx_statement_close", BOOL, false)
            .build();

    @Internal
    @Description("Trace open/close transaction statements")
    public static final Setting<Boolean> trace_tx_statements =
            newBuilder("internal.dbms.debug.trace_tx_statement", BOOL, false).build();

    @Internal
    @Description("Validate if cursors are properly closed")
    public static final Setting<Boolean> track_cursor_close =
            newBuilder("internal.dbms.debug.track_cursor_close", BOOL, false).build();

    @Internal
    @Description("Trace unclosed cursors")
    public static final Setting<Boolean> trace_cursors =
            newBuilder("internal.dbms.debug.trace_cursors", BOOL, false).build();

    @Internal
    @Description("Fail with an exception when a pooled cursor is not returned to its pool. Disabled by default so "
            + "leaks are not fatal in production; the test harness enables it to surface leaks as failures.")
    public static final Setting<Boolean> fail_on_leaked_cursors = newBuilder(
                    "internal.dbms.debug.fail_on_leaked_cursors", BOOL, false)
            .build();

    @Internal
    @Description("Log a warning when a pooled cursor is not returned to its pool, naming the queries that still hold "
            + "a cursor of that kind. Disabled by default; enable to report leaks without failing the transaction.")
    public static final Setting<Boolean> log_leaked_cursors =
            newBuilder("internal.dbms.debug.log_leaked_cursors", BOOL, false).build();

    @Internal
    @Description("Reporting interval for page cache speed logging")
    public static final Setting<Duration> page_cache_tracer_speed_reporting_threshold = newBuilder(
                    "internal.dbms.debug.page_cache_tracer_speed_reporting_threshold", DURATION, ofSeconds(10))
            .build();

    @Internal
    @Description("Logging information about recovered index samples")
    public static final Setting<Boolean> log_recover_index_samples = newBuilder(
                    "internal.dbms.index.sampling.log_recovered_samples", BOOL, false)
            .build();

    @Internal
    @Description("Wait for asynchronous index sample recovery to finish")
    public static final Setting<Boolean> async_recover_index_samples_wait = newBuilder(
                    "internal.dbms.index.sampling.async_recovery_wait", BOOL, true)
            .build();

    @Internal
    @Description("Track heap memory allocations for transactions")
    public static final Setting<Boolean> enable_transaction_heap_allocation_tracking = newBuilder(
                    "internal.dbms.enable_transaction_heap_allocation_tracking", BOOL, false)
            .build();

    @Internal
    @Description("Chunk size for heap memory reservation from the memory pool")
    public static final Setting<Long> initial_transaction_heap_grab_size = newBuilder(
                    "internal.dbms.initial_transaction_heap_grab_size", BYTES, mebiBytes(2))
            .immutable()
            .build();

    @Internal
    @Description("Chunk size for heap memory reservation per worker from the transaction memory pool")
    public static final Setting<Long> initial_transaction_heap_grab_size_per_worker = newBuilder(
                    "internal.dbms.initial_transaction_heap_grab_size_per_worker", BYTES, kibiBytes(128))
            .build();

    @Internal
    @Description("Chunk size for maximum heap memory reservation per worker from the transaction memory pool")
    public static final Setting<Long> max_transaction_heap_grab_size_per_worker = newBuilder(
                    "internal.dbms.max_transaction_heap_grab_size_per_worker", BYTES, null)
            .setDependency(initial_transaction_heap_grab_size)
            .addConstraint(lessThanOrEqualLong(initial_transaction_heap_grab_size))
            .build();
    // setting

    @Internal
    @Description(
            "Default value whether or not to strictly prioritize ids from freelist, as opposed to allocating from high id."
                    + "Given a scenario where there are multiple concurrent calls to allocating IDs"
                    + "and there are free ids on the freelist, some perhaps cached, some not. Thread noticing that there are no free ids cached will try to acquire"
                    + "scanner lock and if it succeeds it will perform a scan and place found free ids in the cache and return. Otherwise:"
                    + "   If `false`: thread will allocate from high id and return, to not block id allocation request."
                    + "   If `true` : thread will await lock released and check cache afterwards. If no id is cached even then it will allocate from high id.")
    public static final Setting<Boolean> strictly_prioritize_id_freelist = newBuilder(
                    "internal.dbms.strictly_prioritize_id_freelist", BOOL, true)
            .build();

    @Internal
    @Description("Block/buffer size for index population")
    public static final Setting<Long> index_populator_block_size = newBuilder(
                    "internal.dbms.index.populator_block_size", BYTES, mebiBytes(1))
            .addConstraint(min(kibiBytes(16)))
            .addConstraint(max((long) Integer.MAX_VALUE))
            .build();

    @Internal
    @Description("Merge factory for index population")
    public static final Setting<Integer> index_populator_merge_factor =
            newBuilder("internal.dbms.index.populator_merge_factor", INT, 8).build();

    @Internal
    @Description("Fall back to the previous implementation of merging sorted entries during index population: "
            + "streams are merged by scanning them for the lowest entry, the sorted parts of the scan are merged "
            + "into the index by a tree of threads merging four streams each, and a new entry is allocated for "
            + "every merged entry. By default all parts are merged by a single thread using a tournament tree "
            + "which recycles its batches.")
    public static final Setting<Boolean> index_populator_legacy_part_merge = newBuilder(
                    "internal.dbms.index.populator_legacy_part_merge", BOOL, false)
            .build();

    @Internal
    @Description("Build the index tree bottom-up from the merged, sorted scan entries during index population, "
            + "filling each node in turn instead of inserting every entry from the root. "
            + "Disabling it falls back to inserting the entries with the regular tree writer.")
    public static final Setting<Boolean> index_populator_sorted_load =
            newBuilder("internal.dbms.index.populator_sorted_load", BOOL, true).build();

    @Internal
    @Description("The number of key ranges the index tree is built in concurrently during index population, when "
            + "internal.dbms.index.populator_sorted_load is enabled. Each range merges its part of every sorted scan "
            + "part and builds its run of leaves on a thread of its own, after which the runs are joined into one tree. "
            + "Fewer ranges are used when there are not enough entries for this many, see "
            + "internal.dbms.index.populator_sorted_load_min_range_size. One builds the tree in a single range.")
    public static final Setting<Integer> index_populator_sorted_load_ranges = newBuilder(
                    "internal.dbms.index.populator_sorted_load_ranges",
                    INT,
                    Math.min(16, Runtime.getRuntime().availableProcessors()))
            .addConstraint(min(1))
            .build();

    @Internal
    @Description("The smallest number of scanned entries per key range which makes building the index tree in "
            + "several ranges worth it, see internal.dbms.index.populator_sorted_load_ranges.")
    public static final Setting<Long> index_populator_sorted_load_min_range_size = newBuilder(
                    "internal.dbms.index.populator_sorted_load_min_range_size", LONG, 1_000_000L)
            .addConstraint(min(1L))
            .build();

    @Internal
    @Description("Enable/disable logging for the id generator")
    public static final Setting<Boolean> id_generator_log_enabled =
            newBuilder("internal.dbms.idgenerator.log.enabled", BOOL, false).build();

    @Internal
    @Description("Enable/disable internal GBPTree log for structural changes for forensics purposes")
    public static final Setting<Boolean> gbptree_structure_log_enabled = newBuilder(
                    "internal.dbms.debug.gbptree_structure_log_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Build a newly created dense node's tree as a sorted load.")
    public static final Setting<Boolean> dense_relationships_store_sorted_load = newBuilder(
                    "internal.db.block.dense_relationships_store_sorted_load", BOOL, true)
            .build();

    @Internal
    @Description("Log file rotation threshold for id generator logging")
    public static final Setting<Long> id_generator_log_rotation_threshold = newBuilder(
                    "internal.dbms.idgenerator.log.rotation_threshold", BYTES, mebiBytes(200))
            .build();

    @Internal
    @Description("Log file prune threshold for id generator logging")
    public static final Setting<Duration> id_generator_log_prune_threshold = newBuilder(
                    "internal.dbms.idgenerator.log.prune_threshold", DURATION, ofDays(2))
            .build();

    @Internal
    @Description("Print stack trace on failed native io buffer allocation")
    public static final Setting<Boolean> print_page_buffer_allocation_trace = newBuilder(
                    "internal.dbms.debug.print_page_buffer_allocation_trace", BOOL, false)
            .build();

    @Internal
    @Description("Queue size for index population batched updates")
    public static final Setting<Integer> index_population_queue_threshold = newBuilder(
                    "internal.dbms.index.population_queue_threshold", INT, 20_000)
            .build();

    @Internal
    @Description("Max size for an index population batch")
    public static final Setting<Long> index_population_batch_max_byte_size = newBuilder(
                    "internal.dbms.index.population_batch_max_byte_size", BYTES, mebiBytes(10))
            .addConstraint(max((long) Integer.MAX_VALUE))
            .build();

    @Internal
    @Description("Timeout for configuration command evaluation, per command.")
    public static final Setting<Duration> config_command_evaluation_timeout = newBuilder(
                    "internal.dbms.config.command_evaluation_timeout", DURATION, ofSeconds(30))
            .build();

    @Internal
    @Description(
            "Whether or not to do additional checks for locks when making changes as part of commit. This may be expensive to enable.")
    public static final Setting<Boolean> additional_lock_verification =
            newBuilder("internal.dbms.extra_lock_verification", BOOL, false).build();

    @Internal
    @Description("Let the IO controller consider/ignore external IO")
    public static final Setting<Boolean> io_controller_consider_external_io = newBuilder(
                    "internal.dbms.io.controller.consider.external.enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("The maximum number of cached entries in count store (based) stores ")
    public static final Setting<Integer> counts_store_max_cached_entries = newBuilder(
                    "internal.dbms.memory.counts_store_max_cached_entries", INT, 1_000_000)
            .build();

    @Internal
    @Description(
            "Whether or not to use multiple threads whilst performing recovery. Provides performance improvement for some workloads.")
    public static final Setting<Boolean> do_parallel_recovery =
            newBuilder("internal.dbms.recovery.enable_parallelism", BOOL, false).build();

    @Internal
    @Description(
            "Whether to update indexes in parallel during parallel recovery (disabled if parallel recover is disabled)")
    public static final Setting<Boolean> do_parallel_index_updates_in_recovery = newBuilder(
                    "internal.dbms.recovery.enable_index_updates_parallelism", BOOL, true)
            .internal()
            .build();

    @Internal
    @Description("Whether or not to log contents of data that is inconsistent when deleting it.")
    public static final Setting<Boolean> log_inconsistent_data_deletion = newBuilder(
                    "internal.dbms.log_inconsistent_data_deletion", BOOL, Boolean.FALSE)
            .dynamic()
            .build();

    @Internal
    @Description("Whether or database should switch to read only mode on disk space problems.")
    public static final Setting<Boolean> dynamic_read_only_failover = newBuilder(
                    "internal.dbms.readonly.failover", BOOL, Boolean.TRUE)
            .dynamic()
            .build();

    @Internal
    @Description(
            "Feature flag to enable/disable planning of cached properties for entities. "
                    + "Disabling this can cause a regression in performance and can cause results to be returned out-of-order under concurrent updates.")
    public static final Setting<Boolean> planning_cache_properties_for_entities_enabled = newBuilder(
                    "internal.cypher.planning_cache_properties_for_entities_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable planning use of intersection scans.")
    public static final Setting<Boolean> planning_intersection_scans_enabled = newBuilder(
                    "internal.cypher.planning_intersection_scans_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable planning use of subtraction scans.")
    public static final Setting<Boolean> planning_subtraction_scans_enabled = newBuilder(
                    "internal.cypher.planning_subtraction_scans_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable use of graph schema optimizations during planning.")
    public static final Setting<Boolean> planning_graph_schema_optimizations_enabled = newBuilder(
                    "internal.cypher.planning_graph_schema_optimizations_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable use of optional match remover during planning.")
    public static final Setting<Boolean> optional_match_remover_enabled = newBuilder(
                    "internal.cypher.planning_optional_match_remover_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable limit-before-count rewriter during planning.")
    public static final Setting<Boolean> planning_limit_before_count_rewriter_enabled = newBuilder(
                    "internal.cypher.planning_limit_before_count_rewriter_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to enable/disable planning of EXISTS subqueries with implicit LIMIT 1.")
    public static final Setting<Boolean> planning_exists_with_implicit_limit_enabled = newBuilder(
                    "internal.cypher.planning_exists_with_implicit_limit_enabled", BOOL, true)
            .build();

    @Internal
    @Description(
            "Feature flag to enable/disable adding AST predicates that (partly) implement RBAC and PBAC security rules.")
    public static final Setting<Boolean> security_aware_planner_ast_predicate_inserter_enabled = newBuilder(
                    "internal.cypher.security_aware_planner_ast_predicate_inserter_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Maximum number of candidates for which we consider all possibilities")
    public static final Setting<Integer> planning_selector_candidates_maximum = newBuilder(
                    "internal.cypher.planning_selector_candidates_maximum", INT, 3)
            .addConstraint(min(1))
            .build();

    @Internal
    @Description(
            "Feature flag to allow/disallow duplicating of subquery expressions (e.g. EXISTS {}) in CNFNormalizer.")
    public static final Setting<Boolean> allow_duplicating_subquery_expressions_in_cnf_normalizer = newBuilder(
                    "internal.cypher.allow_duplicating_subquery_expressions_in_cnf_normalizer", BOOL, true)
            .build();

    @Internal
    @Description("Feature flag to allow/disallow planning of merge join.")
    public static final Setting<Boolean> planning_merge_join_enabled = newBuilder(
                    "internal.cypher.planning_merge_join_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Feature flag to allow/disallow the optimizing merge rewriter creating MergeUniqueNode and MergeInto.")
    public static final Setting<Boolean> merge_optimization_enabled =
            newBuilder("internal.cypher.merge_optimization_enabled", BOOL, true).build();

    @Internal
    @Description(
            "Feature flag to enable planning of the remote node index seek operators (RemoteNodeIndexSeek, RemoteNodeUniqueIndexSeek) in sharded databases.")
    public static final Setting<Boolean> remote_node_index_seek =
            newBuilder("internal.cypher.remote_node_index_seek", BOOL, true).build();

    @Internal
    @Description(
            "Feature flag to enable planning of the remote relationship index seek operators (RemoteDirectedRelationshipIndexSeek and variants) in sharded databases (currently only read-only queries).")
    public static final Setting<Boolean> remote_relationship_index_seek = newBuilder(
                    "internal.cypher.remote_relationship_index_seek", BOOL, false)
            .build();

    public enum RemoteNodeIndexWriteOperators {
        NON_LOCKING,
        UNIQUE_INDEX_LOCKING,
        MERGE_UNIQUE_NODE,
        CALL_IN_TRANSACTIONS
    }

    @Internal
    @Description("Set this to enable the use of FLOAT16/BFLOAT16 vector coordinate types in Cypher.")
    public static final Setting<Boolean> cypher_float_coordinate_types_enabled = newBuilder(
                    "internal.cypher.float16_coordinate_types_enabled", BOOL, false)
            .immutable()
            .build();

    @Internal
    @Description(
            "Feature flag to allow/disallow planning of vector SEARCH with simple patterns with predicates using a match-filter instead of a post-filter.")
    public static final Setting<Boolean> use_match_filter_for_simple_patterns = newBuilder(
                    "internal.cypher.use_match_filter_for_simple_patterns", BOOL, false)
            .build();

    @Internal
    @Description(
            "Control flags to decide whether to plan remote (unique) node index seeks and remote merge unique node operators on the RHS of write queries in sharded databases.")
    public static final Setting<Set<RemoteNodeIndexWriteOperators>> remote_node_index_write_operators = newBuilder(
                    "internal.cypher.remote_node_index_write_operators",
                    setOf(ofEnum(RemoteNodeIndexWriteOperators.class)),
                    Set.of(
                            RemoteNodeIndexWriteOperators.NON_LOCKING,
                            RemoteNodeIndexWriteOperators.CALL_IN_TRANSACTIONS))
            .build();

    @Internal
    @Description("A legacy feature flag enabling Sharded Property Databases feature. This flag has no longer any use"
            + "and is part of the settings only for backward compatibility reasons.")
    public static final Setting<Boolean> spd_enabled = newBuilder(
                    "internal.dbms.sharded_property_database.enabled", BOOL, true)
            .build();

    @Internal
    @Description(
            "Limits the maximum amount of off-heap memory the consistency checker will allocate. The value is given as a factor between 0.1 .. 1 "
                    + "and will be multiplied with actual available memory to get the effectively available amount of memory taken into consideration")
    public static final Setting<Double> consistency_check_memory_limit_factor = newBuilder(
                    "internal.consistency_checker.memory_limit_factor", DOUBLE, 0.9D)
            .addConstraint(min(0.1D))
            .addConstraint(max(1D))
            .build();

    @Description("Allow database to use dedicated transaction appender writer thread.")
    @Internal
    public static final Setting<Boolean> dedicated_transaction_appender = newBuilder(
                    "internal.dbms.tx.logs.dedicated.appender", BOOL, Boolean.FALSE)
            .build();

    @Internal
    @Description("Enable per page file metrics collection in a default page cache and cursor tracer.")
    public static final Setting<Boolean> per_file_metrics_counters =
            newBuilder("internal.dbms.page.file.tracer", BOOL, false).build();

    @Internal
    @Description("Enables sketching of next transaction log file in the background during reverse recovery.")
    public static final Setting<Boolean> pre_sketch_transaction_logs =
            newBuilder("internal.dbms.tx_log.presketch", BOOL, false).build();

    @Internal
    @Description("If set, the database will locate token index files in the old location and under the old name."
            + "This is just a temporary setting to be used when the relocation of these indexes is under development")
    public static final Setting<Boolean> use_old_token_index_location = newBuilder(
                    "internal.dbms.use_old_token_index_location", BOOL, false)
            .build();

    @Description("Whether or not to do parallel index writes during online transaction application")
    @Internal
    public static final Setting<Boolean> parallel_index_updates_apply = newBuilder(
                    "internal.dbms.parallel_index_updates_apply", BOOL, false)
            .build();

    @Description("Whether to offload buffered IDs for freeing to disk, rather than to keep them in memory")
    @Internal
    public static final Setting<Boolean> buffered_ids_offload =
            newBuilder("internal.dbms.id_buffering.offload_to_disk", BOOL, true).build();

    @Internal
    @Description(
            "Max number of processors used when upgrading the store. Defaults to the number of processors available to the JVM. "
                    + "There is a certain amount of minimum threads needed so for that reason there is no lower bound for this "
                    + "value. For optimal performance this value shouldn't be greater than the number of available processors.")
    public static final Setting<Integer> upgrade_processors = newBuilder("internal.dbms.upgrade_max_processors", INT, 0)
            .addConstraint(min(0))
            .dynamic()
            .build();

    @Internal
    @Description(
            "Maximum size after which the planner will not attempt to plan the disjunction of predicates on a single variable as a distinct union."
                    + "For example, given the following pattern: `()-[e:FOO|BAR|BAZ]->()`, the planner will attempt to plan a union of `e:Foo`, `e:Bar`, and `e:Baz`"
                    + "unless `internal.cypher.predicates_as_union_max_size` is less than 3.")
    public static final Setting<Integer> predicates_as_union_max_size = newBuilder(
                    "internal.cypher.predicates_as_union_max_size", INT, 255)
            .addConstraint(min(0))
            .build();

    public enum ExtractLiteral {
        ALWAYS,
        NEVER,
        IF_NO_PARAMETER
    }

    @Internal
    @Description("Set this to specify the literal extraction strategy")
    public static final Setting<ExtractLiteral> extract_literals = newBuilder(
                    "internal.cypher.extract_literals", ofEnum(ExtractLiteral.class), ExtractLiteral.ALWAYS)
            .build();

    @Internal
    @Description("Set this to expose the fully obfuscated (all-literals) view of executing queries, "
            + "independent of db.logs.query.obfuscate_literals. Disabling this is a fail-safe that "
            + "restores the previous behavior, where the all-literals view is only available when "
            + "db.logs.query.obfuscate_literals is enabled.")
    public static final Setting<Boolean> expose_fully_obfuscated_query_view = newBuilder(
                    "internal.dbms.expose_fully_obfuscated_query_view", BOOL, true)
            .build();

    @Internal
    @Description("Set this to render each obfuscated literal in the query log as a parameter-style token "
            + "carrying its type, e.g. $`OBFUSCATED STRING 1`, instead of a bare \\*\\*\\*\\*\\*\\*. Tokens are "
            + "numbered per type in query-text order. This is a breaking change to the query-log format and is "
            + "gated off by default.")
    public static final Setting<Boolean> obfuscated_query_log_literal_type_hints = newBuilder(
                    "internal.dbms.cypher.obfuscated_query_log_literal_type_hints", BOOL, false)
            .dynamic()
            .build();

    public static SettingValueParser<Set<Map<String, String>>> HistogramsOfStandardBucketTypeParser =
            setOf(new SettingValueParsers.MapPattern(
                    Set.of("entityType", "labelOrType", "property", "min", "max", "selectivity"),
                    Set.of("entityType", "labelOrType", "property", "min", "max", "selectivity")));

    /**
     * This option allows histograms to be loaded through the configuration file, serialized per bucket.
     * Specify a bucket using key-value pairs separated by semicolons: key1=value1;key2=value2;key3=value3
     * Each bucket should have the following keys: entityType, labelOrType, property, min, max, selectivity
     * Combine the buckets using commas: bucket1,bucket2,bucket3
     * <p>
     * All buckets with the same values for entityType, labelOrType and property will become a single histogram.
     * Different values for EntityType, labelOrType and property will lead to the construction of multiple histograms.
     * If you want the histograms to be used during planning, you will have to disable literal extraction completely for
     * now.
     * <p>
     * Example:
     * internal.cypher.extract_literals=NEVER
     * internal.cypher.histograms_standard_type_buckets= \
     *    labelOrType=Person;property=prop;min=10;max=20;selectivity=0.28;entityType=node, \
     *    labelOrType=Person;property=prop;min=20;max=30;selectivity=0.48;entityType=node, \
     *    labelOrType=Person;property=prop;min=30;max=40;selectivity=0.05;entityType=node, \
     *    labelOrType=Person;property=prop;min=40;max=50;selectivity=0.19;entityType=node
     *
     */
    @Internal
    @Description("Add histogram using configuration.")
    public static final Setting<Set<Map<String, String>>> histogram_data = newBuilder(
                    "internal.cypher.histograms_standard_type_buckets",
                    HistogramsOfStandardBucketTypeParser,
                    new HashSet<>())
            .build();

    @Internal
    @Description("Use size of lists and strings of provided parameter values in planning")
    public static final Setting<Boolean> cypher_size_hint_parameters =
            newBuilder("internal.cypher.use_parameter_size", BOOL, true).build();

    @Internal
    @Description("Resolve simple dynamic expressions during AST rewriting")
    public static final Setting<Boolean> resolve_simple_dynamic_expressions = newBuilder(
                    "internal.cypher.resolve_simple_dynamic_expressions", BOOL, false)
            .build();

    @Internal
    @Description("Multi versioned store transaction chunk size.")
    public static final Setting<Long> multi_version_transaction_chunk_size = newBuilder(
                    "internal.db.multiversion.transaction.chunk.size", BYTES, mebiBytes(10))
            .build();

    @Internal
    @Description("Terminate transaction validation as soon as validation page lock acquisition fails.")
    public static final Setting<Boolean> multi_version_transaction_validation_fail_fast = newBuilder(
                    "internal.db.multiversion.transaction.validation.fail_fast", BOOL, true)
            .dynamic()
            .build();

    @Internal
    @Description("Dump transaction validation page locks on multi versioned transaction failure.")
    public static final Setting<Boolean> multi_version_dump_transaction_validation_page_locks = newBuilder(
                    "internal.db.multiversion.transaction.validation.locks.dump", BOOL, false)
            .build();

    @Internal
    @Description("Allow transaction visibility refresh on all types of transactions regardless of origin.")
    public static final Setting<Boolean> multi_version_transaction_visibility_refresh_all = newBuilder(
                    "internal.db.multiversion.transaction.visibility.refresh_all.enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Enable ability of transaction visibility refresh.")
    public static final Setting<Boolean> multi_version_transaction_visibility_refresh = newBuilder(
                    "internal.db.multiversion.transaction.visibility.refresh_enabled", BOOL, true)
            .dynamic()
            .build();

    @Internal
    @Description("Enable ability of transaction visibility refresh.")
    public static final Setting<Long> multi_version_deletion_additional_reservation_size = newBuilder(
                    "internal.db.multiversion.transaction.deletion.reservation.size", BYTES, 256L)
            .dynamic()
            .build();

    @Internal
    @Description("Page Cache Warmer blocks database start until it's completed")
    public static final Setting<Boolean> pagecache_warmup_blocking = newBuilder(
                    "internal.db.memory.pagecache.warmup.blocking_enabled", BOOL, false)
            .build();

    @Internal
    @Description("A feature toggle behind which change data capture feature is developed")
    public static final Setting<Boolean> change_data_capture =
            newBuilder("internal.dbms.change_data_capture", BOOL, true).build();

    @Internal
    @Description("A feature toggle behind which the relationship property value access rule feature is developed")
    public static final Setting<Boolean> relationship_property_value_access_rules = newBuilder(
                    "internal.dbms.feature_flag.relationship_property_value_access_rules", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which the attribute based access control feature is developed")
    public static final Setting<Boolean> attribute_based_access_control = newBuilder(
                    "internal.dbms.feature_flag.attribute_based_access_control", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which native user tags are developed")
    public static final Setting<Boolean> user_tags =
            newBuilder("internal.dbms.feature_flag.user_tags", BOOL, true).build();

    @Internal
    @Description("A feature toggle behind which plugin user tags are developed")
    public static final Setting<Boolean> plugin_user_tags = newBuilder(
                    "internal.dbms.feature_flag.plugin_user_tags", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which property-based access control rules matching a value "
            + "against a list-valued property (`<value> IN n.property`) are developed")
    public static final Setting<Boolean> value_in_list_property = newBuilder(
                    "internal.dbms.feature_flag.value_in_list_property", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which property-based access control rules using the "
            + "abac.native.user_tags() function (`n.property IN abac.native.user_tags()`) are developed")
    public static final Setting<Boolean> user_tags_in_property_rules = newBuilder(
                    "internal.dbms.feature_flag.user_tags_in_property_rules", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which the ontology feature is developed")
    public static final Setting<Boolean> ontology =
            newBuilder("internal.dbms.feature_flag.ontology", BOOL, false).build();

    @Internal
    @Description("A feature toggle behind which show setting feature is developed")
    public static final Setting<Boolean> show_setting =
            newBuilder("internal.dbms.show_setting", BOOL, true).build();

    @Internal
    @Description("A feature toggle behind which oidc credential forwarding is developed")
    public static final Setting<Boolean> oidc_credential_forwarding_enabled = newBuilder(
                    "internal.cypher.enable_oidc_credential_forwarding", BOOL, true)
            .build();

    @Internal
    @Description("A feature toggle behind which out of disk space protection feature is developed")
    public static final Setting<Boolean> out_of_disk_space_protection = newBuilder(
                    "internal.dbms.out_of_disk_space_protection", BOOL, false)
            .build();

    @Internal
    @Description("A feature toggle behind which the secrets manager feature is developed")
    public static final Setting<Boolean> secrets_manager_enabled =
            newBuilder("internal.dbms.secrets_manager_enabled", BOOL, false).build();

    @Internal
    @Description("Just to be used in tests: A way to indicate to fallback to latest dbms runtime component version. "
            + "Can be needed when purposefully not initializing the system graph, but testing newer features")
    public static final Setting<Boolean> fallback_to_latest_runtime_version = newBuilder(
                    "internal.dbms.fallback_to_latest_runtime_version", BOOL, false)
            .build();

    @Internal
    @Description("Just to be used in tests: A way to set the latest dbms runtime component version. "
            + "Can be useful for writing upgrade tests for coming versions")
    public static final Setting<Integer> latest_runtime_version =
            newBuilder("internal.dbms.latest_runtime_version", INT, null).build();

    @Internal
    @Description("Just to be used in tests: A way to set the latest kernel version. "
            + "Can be useful for writing upgrade tests for coming versions")
    public static final Setting<Byte> latest_kernel_version = newBuilder(
                    "internal.dbms.latest_kernel_version", UNSIGNED_BYTE, null)
            .build();

    @Internal
    @Description("Just to be used in tests: A way to make envelope log format the format on GLORIOUS_FUTURE.")
    public static final Setting<Boolean> envelope_log_format_on_future = newBuilder(
                    "internal.dbms.envelope_log_format_on_future", BOOL, false)
            .build();

    @Internal
    @Description("A way to turn on the next log format. Any new databases will get the format and any existing "
            + "ones will upgrade to it on the next kernel version upgrade.")
    public static final Setting<Boolean> allow_new_log_format_on_upgrade_or_create = newBuilder(
                    "internal.dbms.allow_new_log_format_on_upgrade_or_create", BOOL, false)
            .build();

    @Internal
    @Description("System database store format.")
    public static final Setting<String> system_database_format = newBuilder(
                    "internal.dbms.system_database_format", STRING, "aligned")
            .build();

    @Internal
    @Description("Whether the transaction log is merged with replication log.")
    public static final Setting<Boolean> merged_log =
            newBuilder("internal.dbms.merged_log", BOOL, false).build();

    @Internal
    @Description("""
            Ask page cache to close memory allocator on shutdown to clear native memory allocated for page cache pages.
            WARNING: This setting is dangerous and must only be enabled if you completely confident that there are no leaked page cursors.
            Otherwise it can result in VM crashes
            """)
    public static final Setting<Boolean> close_allocator_on_shutdown = newBuilder(
                    "internal.dbms.page_cache_close_allocator_on_shutdown", BOOL, false)
            .build();

    @Internal
    @Description("Pre-touch every memory page of page cache on startup. Linux only.")
    public static final Setting<Boolean> page_cache_allocator_pre_touch = newBuilder(
                    "internal.dbms.page_cache_allocator_pre_touch", BOOL, false)
            .build();

    @Internal
    @Description(
            "Whether to allow a system graph upgrade to happen automatically (and the procedures becomes no-ops), or should "
                    + "upgrades be done via procedures. Default is true for both editions and all DBMS layouts.")
    @Deprecated(since = "5.9.0")
    public static final Setting<Boolean> automatic_upgrade_enabled =
            newBuilder("internal.dbms.automatic_upgrade.enabled", BOOL, true).build();

    @Internal
    @Description("The length of time to wait in the upgrade procedures for automatic upgrade to complete an upgrade "
            + "in the background, before just returning 'upgrade pending'.")
    @Deprecated(since = "5.9.0")
    public static final Setting<Duration> upgrade_procedure_wait_timeout = newBuilder(
                    "internal.dbms.upgrade.procedure.wait_timeout", DURATION, Duration.ofSeconds(30))
            .build();

    @Internal
    @Description("The size of remote read batches for SPD")
    public static final Setting<Integer> sharded_property_database_batch_size = newBuilder(
                    "internal.dbms.sharded_property_database.batch_size", INT, 8192)
            .build();

    @Internal
    @Description("A feature toggle behind which composite queries are routed through the new query router stack")
    public static final Setting<Boolean> composite_queries_with_query_router = newBuilder(
                    "internal.dbms.query_router.composite_queries", BOOL, false)
            .build();

    @Internal
    @Description("Set to `true` to enable internal error tracing (Currently only Block format).")
    public static final Setting<Boolean> trace_internal_transaction_errors = newBuilder(
                    "internal.db.transaction.trace_internal_errors", BOOL, false)
            .build();

    @Internal
    @Description(
            "Log query plans to a separate plan log file whenever a new plan is computed and inserted into the execution plan cache.")
    public static final Setting<Boolean> log_query_plan_enabled = newBuilder(
                    "internal.dbms.logs.query.plan_log_enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Periodically collect graph counts (node/relationship/index/constraint statistics) "
            + "and log them to a separate graph stats log file.")
    public static final Setting<Boolean> graph_stats_collection_enabled = newBuilder(
                    "internal.dbms.logs.graph_stats.collection_enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("The interval between periodic graph stats collections.")
    public static final Setting<Duration> graph_stats_collection_interval = newBuilder(
                    "internal.dbms.logs.graph_stats.collection_interval", DURATION, Duration.ofHours(24))
            .dynamic()
            .build();

    @Internal
    @Description("How much a graph stats snapshot needs to have diverged from the previously logged one "
            + "before it is logged again, expressed as the maximum relative difference across all "
            + "compared entries. Independent of `dbms.cypher.statistics_divergence_threshold`.")
    public static final Setting<Double> graph_stats_collection_divergence_threshold = newBuilder(
                    "internal.dbms.logs.graph_stats.divergence_threshold", DOUBLE, 0.75)
            .addConstraint(range(0.0, 1.0))
            .dynamic()
            .build();

    @Internal
    @Description("Log whether the query plan served from one of the query caches.")
    public static final Setting<Boolean> log_query_cache_usage = newBuilder(
                    "internal.dbms.logs.query.query_cache_usage", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Log the hash of query cache key.")
    public static final Setting<Boolean> log_query_cache_key = newBuilder(
                    "internal.dbms.logs.query.query_cache_key", BOOL, true)
            .dynamic()
            .build();

    @Internal
    @Description("Log the hash of query cache key also in the plain text query log. "
            + "The parent setting `internal.dbms.logs.query.query_cache_key` also has to be enabled for "
            + "this setting to have effect.")
    public static final Setting<Boolean> log_query_cache_key_plain_text = newBuilder(
                    "internal.dbms.logs.query.query_cache_key_plain_text", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Log the classification of the error status.")
    public static final Setting<Boolean> log_status_classification = newBuilder(
                    "internal.dbms.logs.query.log_status_classification", BOOL, false)
            .build();

    @Internal
    @Description("Log query statistics. ")
    public static final Setting<Boolean> log_query_statistics = newBuilder(
                    "internal.dbms.logs.query.log_query_statistics", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("The maximum period of time to wait for changes to the transaction log (specifically to get the "
            + "position after the last committed transaction). This is an upper bound as further subscriber requests "
            + "will always lead to fetching the latest transaction details.")
    public static final Setting<Duration> cdc_log_change_max_refresh_interval = newBuilder(
                    "internal.db.cdc.log_change_max_refresh_interval", DURATION, Duration.ofSeconds(1))
            .build();

    @Internal
    @Description("Multiversion degree store root mapping cache size.")
    public static final Setting<Long> multi_version_degreestore_mapping_cache_size = newBuilder(
                    "internal.dbms.multiversion_degreestore_mapping_cache_size", BYTES, mebiBytes(10))
            .build();

    @Internal
    @Description("The non-reloadable namespaces for procedures that we know are not reloadable, such as APOC-core.")
    public static final Setting<List<String>> non_reloadable_procedure_namespaces = newBuilder(
                    "internal.dbms.non_reloadable_procedure_namespaces",
                    listOf(STRING),
                    List.of("apoc.*", "aura.*", "gds.*"))
            .build();

    @Internal
    @Description(
            "Feature flag to enable/disable the use of soft references for Cypher query caches (Executable query and Logical plan caches only). "
                    + "The cache will consist of one part strongly referenced items and one part softly referenced items, which can be individually sized. "
                    + "Softly referenced objects can be cleared at any time by the garbage collector in response to memory demand. "
                    + "The total maximum number of entries per cache will be the sum of 'internal.memory.query_cache.strong.num_entries' and 'internal.server.memory.query_cache.soft.num_entries',"
                    + "The soft cache is experimental and disabled by default. ")
    public static final Setting<Boolean> cypher_soft_cache_enabled =
            newBuilder("internal.cypher.enable_soft_query_cache", BOOL, false).build();

    @Internal
    @Description(
            "Size of the query cache with strong references. "
                    + "This setting is only deciding cache size when `internal.cypher.enable_soft_query_cache` is set to `true`.")
    public static final Setting<Integer> query_cache_strong_size = newBuilder(
                    "internal.server.memory.query_cache.strong_cache_num_entries", INT, 200)
            .addConstraint(min(0))
            .dynamic()
            .build();

    @Internal
    @Description(
            "Size of the query cache with soft references. "
                    + "This setting is only deciding cache size when `internal.cypher.enable_soft_query_cache` is set to `true`.")
    public static final Setting<Integer> query_cache_soft_size = newBuilder(
                    "internal.server.memory.query_cache.soft_cache_num_entries", INT, 800)
            .addConstraint(min(0))
            .dynamic()
            .build();

    @Internal
    @Description("The maximum size of a raw text query to be cached in the outer executable query cache, "
            + "the preparser cache, and the AST cache, where the "
            + "query text is used as the cache key. This limit is used to prevent huge query strings from occupying too "
            + "much memory in the query cache, as such queries are often the result of programmatic generation and are unlikely "
            + "to be reused before auto-parameterization is applied.")
    public static final Setting<Long> query_cache_max_query_text_size = newBuilder(
                    "internal.server.memory.query_cache.max_query_text_size", BYTES, kibiBytes(128))
            .addConstraint(min(0L))
            .dynamic()
            .build();

    @Internal
    @Description(
            "The maximum size of the AST (Abstract Syntax Tree) of the query for it to be cached in the logical plan cache "
                    + "where the AST is used as the cache key. This limit is used to prevent huge queries from occupying too "
                    + "much memory in the query cache, as such queries are often the result of programmatic generation and are unlikely "
                    + "to be reused."
                    + "WARNING: This value should not be expected to have a definitive and stable unit, and is subject to refinement over time.")
    public static final Setting<Long> query_cache_max_ast_size = newBuilder(
                    "internal.server.memory.query_cache.max_ast_size", LONG, -1L)
            .addConstraint(min(-1L))
            .dynamic()
            .build();

    @Internal
    @Description(
            "The maximum size of the Logical Plan of the query for it to be cached in the execution plan cache "
                    + "where the logical plan is used as the cache key. This limit is used to prevent huge queries from occupying too "
                    + "much memory in the query cache, as such queries are often the result of programmatic generation and are unlikely "
                    + "to be reused."
                    + "WARNING: This value should not be expected to have a definitive and stable unit, and is subject to refinement over time.")
    public static final Setting<Long> query_cache_max_logical_plan_size = newBuilder(
                    "internal.server.memory.query_cache.max_logical_plan_size", LONG, -1L)
            .addConstraint(min(-1L))
            .dynamic()
            .build();

    @Internal
    @Description("Time to wait before sending the first UDC ping.")
    public static final Setting<Long> udc_initial_delay_ms = newBuilder(
                    "internal.dbms.usage_report.initial_delay_ms", LONG, MINUTES.toMillis(10))
            .build();

    @Internal
    @Description("Interval of the UDC pings.")
    public static final Setting<Long> udc_report_interval_ms = newBuilder(
                    "internal.dbms.usage_report.report_interval_ms", LONG, DAYS.toMillis(1))
            .build();

    @Internal
    @Description("Enable/disable network communications for UDP pings, useful for testing purposes.")
    public static final Setting<Boolean> udc_network_enabled = newBuilder(
                    "internal.dbms.usage_report.udc_network_enabled", BOOL, true)
            .build();

    @Internal
    @Description("Id controller maintenance interval")
    public static final Setting<Duration> id_controller_maintenance_interval = newBuilder(
                    "internal.db.idcontroller.maintenance_interval", DURATION, ofMillis(400))
            .build();

    public enum RemoteBatchPropertiesImplementation {
        PLANNER,
        SKIP_REMOTE_BATCHING
    }

    @Internal
    @Description("Choose the remote batch properties implementation")
    public static final Setting<RemoteBatchPropertiesImplementation> cypher_remote_batch_properties_implementation =
            newBuilder(
                            "internal.cypher.remote_batch_properties_implementation",
                            ofEnum(RemoteBatchPropertiesImplementation.class),
                            RemoteBatchPropertiesImplementation.PLANNER)
                    .build();

    @Internal
    @Description("Push valid operators into Remote Batch Properties")
    public static final Setting<Boolean> push_operators_into_remote_batch_properties = newBuilder(
                    "internal.cypher.push_operators_into_remote_batch_properties", BOOL, false)
            .build();

    @Internal
    @Description("Allow duplicated setting declarations when strict validation is enabled.")
    public static final Setting<Boolean> strict_config_validation_allow_duplicates = newBuilder(
                    "internal.server.config.strict_validation.allow_duplicates.enabled", BOOL, false)
            .build();

    @Internal
    @Description("Enforce index commands generation.")
    public static final Setting<Boolean> multiversion_index_commands_enabled = newBuilder(
                    "internal.db.multiversion.index.commands.enabled", BOOL, true)
            .build();

    @Internal
    @Description("Indicates that the application is running within an Aura environment.")
    public static final Setting<Boolean> enable_aura_profile =
            newBuilder("internal.dbms.enable_aura_profile", BOOL, false).build();

    @Internal
    @Description("The maximum amount of time to wait for terminated transactions to start closing before allowing "
            + "initiated database shutdown to continue")
    public static final Setting<Duration> shutdown_terminated_transaction_wait_timeout = newBuilder(
                    "internal.db.transaction.shutdown_terminated_transaction_wait_timeout", DURATION, ofMinutes(1))
            .build();

    public enum ProcedureClassPreloading {
        // All classes are preloaded from the plugins before filtering
        ALL,
        // Only plugin classes with procedure, or function api annotations are directly loaded,
        // with dependencies loaded indirectly only
        ANNOTATED
    }

    @Internal
    @Description("")
    public static final Setting<Boolean> spd_import_enabled =
            newBuilder("internal.db.spd_import.enabled", BOOL, false).build();

    @Internal
    @Description("")
    public static final Setting<Path> spd_import_work_directory = newBuilder(
                    "internal.db.spd_import.work_directory", PATH, Path.of("spd_import_work_directory"))
            .setDependency(GraphDatabaseSettings.data_directory)
            .immutable()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_off_heap_memory_limit = newBuilder(
                    "internal.db.spd_import.off_heap_memory_limit", BYTES, null)
            .build();

    @Internal
    @Description("")
    public static final Setting<Integer> spd_import_worker_threads = newBuilder(
                    "internal.db.spd_import.worker_threads",
                    INT,
                    Runtime.getRuntime().availableProcessors())
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_segment_memory_reclaim = newBuilder(
                    "internal.db.spd_import.segment_memory_reclaim", DOUBLE, 0.1)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_segment_memory_reclaim_trigger = newBuilder(
                    "internal.db.spd_import.segment_memory_reclaim_trigger", DOUBLE, 0.5)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_segment_buffer_size = newBuilder(
                    "internal.db.spd_import.segment_buffer_size", BYTES, mebiBytes(8))
            .addConstraint(max(gibiBytes(2)))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_import_buffer_max_direct_memory_fraction = newBuilder(
                    "internal.db.spd_import.buffer_max_direct_memory_fraction", DOUBLE, 0.001)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_segment_increment_size = newBuilder(
                    "internal.db.spd_import.segment_increment_size", BYTES, mebiBytes(1))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_import_segment_records_heap_limit = newBuilder(
                    "internal.db.spd_import.segment_records_heap_limit", DOUBLE, 0.1)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Integer> spd_import_max_segment_records = newBuilder(
                    "internal.db.spd_import.max_segment_records", INT, 100_000)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_import_segment_max_memory_fraction = newBuilder(
                    "internal.db.spd_import.segment_max_memory_fraction", DOUBLE, 0.2)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_io_buffer_size = newBuilder(
                    "internal.db.spd_import.io_buffer_size", BYTES, mebiBytes(2))
            .addConstraint(max(gibiBytes(2)))
            .dynamic()
            .build();

    @Internal
    @Description("Limit the amount of memory the experimental batch importer may allocate, in bytes (or kibibytes "
            + "with the 'k' suffix, mebibytes with 'm' and gibibytes with 'g'). Zero means 'unlimited'.\n"
            + "An import running inside a running dbms shares the machine with transactions on other "
            + "databases; this is what keeps it from taking the heap out from under them. Given a limit it "
            + "plans within it and fails cleanly when it cannot, rather than failing the whole server with "
            + "an OutOfMemoryError.")
    public static final Setting<Long> sleipnir_import_max_memory = newBuilder(
                    "internal.db.import.max_memory", BYTES, 0L)
            .addConstraint(any(min(mebiBytes(10)), is(0L)))
            .build();

    @Internal
    @Description("")
    public static final Setting<Integer> spd_import_merge_step =
            newBuilder("internal.db.spd_import.merge_step", INT, 50).dynamic().build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_import_heap_for_entity_tasks = newBuilder(
                    "internal.db.spd_import.heap_for_entity_tasks", DOUBLE, 0.05)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Double> spd_import_prefetcher_heap_fraction = newBuilder(
                    "internal.db.spd_import.prefetcher_heap_fraction", DOUBLE, 0.01)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_prefetcher_batch_size = newBuilder(
                    "internal.db.spd_import.prefetcher_batch_size", BYTES, mebiBytes(2))
            .addConstraint(max(gibiBytes(1)))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Long> spd_import_entity_encoding_buffer_initial_capacity = newBuilder(
                    "internal.db.spd_import.entity_encoding_buffer_initial_capacity", BYTES, 10 * 1024L)
            .dynamic()
            .build();

    @Internal
    @Description("A setting used only in tests to override the memery limit for batches used during store creation. "
            + "Its purpose is being able to test the code path dealing with oversized nodes "
            + "without creating an IT with huge number of relationships and consuming too much memory.")
    public static final Setting<Integer> spd_import_batch_memory_limit_override = newBuilder(
                    "internal.db.spd_import.batch_memory_limit_override", INT, null)
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<SocketAddress> spd_import_rpc_listen_address = newBuilder(
                    "internal.db.spd_import.rpc.listen_address", SOCKET_ADDRESS, new SocketAddress(8000))
            .setDependency(default_listen_address)
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_rpc_poll_interval = newBuilder(
                    "internal.db.spd_import.rpc.poll_interval", DURATION, ofSeconds(1))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_termination_check_interval = newBuilder(
                    "internal.db.spd_import.termination_check_interval", DURATION, ofSeconds(1))
            .dynamic()
            .build();

    @Internal
    @Description("How often the SPD import scans its stores directory for stores marked for deletion.")
    public static final Setting<Duration> spd_import_store_gc_interval = newBuilder(
                    "internal.db.spd_import.store_gc_interval", DURATION, ofMinutes(2))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_progress_collect_interval = newBuilder(
                    "internal.db.spd_import.progress_collect_interval", DURATION, ofSeconds(1))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_progress_log_update_interval = newBuilder(
                    "internal.db.spd_import.progress_log_update_interval", DURATION, ofMinutes(1))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_rpc_report_interval = newBuilder(
                    "internal.db.spd_import.rpc.report_interval", DURATION, ofMinutes(1))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Boolean> spd_import_rpc_retry =
            newBuilder("internal.db.spd_import.rpc.retry", BOOL, true).dynamic().build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_rpc_retry_interval = newBuilder(
                    "internal.db.spd_import.rpc.retry_interval", DURATION, ofSeconds(1))
            .dynamic()
            .build();

    @Internal
    @Description("Maximum time an SPD import RPC call keeps retrying transient errors before giving up, "
            + "measured from the first failure of the call.")
    public static final Setting<Duration> spd_import_rpc_max_retry_duration = newBuilder(
                    "internal.db.spd_import.rpc.max_retry_duration", DURATION, ofMinutes(5))
            .build();

    @Internal
    @Description("Time per GiB of the response size that a file download keeps retrying transient errors. "
            + "The resulting duration is used if it is larger than the max retry duration.")
    public static final Setting<Duration> spd_import_rpc_max_retry_duration_per_gb = newBuilder(
                    "internal.db.spd_import.rpc.max_retry_duration_per_gb", DURATION, ofMinutes(1))
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_rpc_connect_timeout = newBuilder(
                    "internal.db.spd_import.rpc.connect_timeout", DURATION, ofSeconds(30))
            .dynamic()
            .build();

    @Internal
    @Description("")
    public static final Setting<Duration> spd_import_rpc_request_timeout = newBuilder(
                    "internal.db.spd_import.rpc.request_timeout", DURATION, ofMinutes(5))
            .dynamic()
            .build();

    @Internal
    @Description("Time after which the SPD import RPC server closes a connection that has not transferred any data, "
            + "for example when a client stops reading a file download.")
    public static final Setting<Duration> spd_import_rpc_server_idle_timeout = newBuilder(
                    "internal.db.spd_import.rpc.server_idle_timeout", DURATION, ofMinutes(2))
            .build();

    @Internal
    @Description("Select how eagerly procedure loader will class load procedures")
    public static final Setting<ProcedureClassPreloading> preload = newBuilder(
                    "internal.dbms.procedures.preload",
                    ofEnum(ProcedureClassPreloading.class),
                    ProcedureClassPreloading.ANNOTATED)
            .build();

    // Heap estimator cache settings

    @Internal
    @Description("Enable the use of a heap estimator cache that can reduce heap usage overestimation of large objects "
            + " in some queries.")
    public static final Setting<HeapEstimatorCachePreset> heap_estimator_cache_preset = newBuilder(
                    "internal.server.heap_estimator_cache.preset",
                    ofEnum(HeapEstimatorCachePreset.class),
                    HeapEstimatorCachePreset.DEFAULT)
            .dynamic()
            .build();

    public enum HeapEstimatorCachePreset {
        DEFAULT,
        DISABLED,
        SMALL,
        LARGE,
        CUSTOM
    }

    @Internal
    @Description(
            "The maximum size of a heap estimator cache instance. "
                    + "This setting only takes effect in combination with 'internal.server.heap_estimator_cache.preset' set to 'custom'.")
    public static final Setting<Integer> heap_estimator_cache_size_limit = newBuilder(
                    "internal.server.heap_estimator_cache.size_limit", INT, HeapEstimatorCacheConfig.DEFAULT_SIZE_LIMIT)
            .addConstraint(min(0))
            .dynamic()
            .build();

    @Internal
    @Description(
            "The estimated heap usage threshold in bytes for an object to be considered a large object by "
                    + " the heap estimator cache. Only objects larger than this threshold will be considered for caching. "
                    + "This setting only takes effect in combination with 'internal.server.heap_estimator_cache.preset' set to 'custom'.")
    public static final Setting<Long> heap_estimator_cache_large_object_threshold = newBuilder(
                    "internal.server.heap_estimator_cache.large_object_threshold",
                    BYTES,
                    HeapEstimatorCacheConfig.DEFAULT_LARGE_OBJECT_THRESHOLD)
            .addConstraint(min(0L))
            .dynamic()
            .build();

    @Internal
    @Description(
            "A custom value to return in the 'versions' column of the `dbms.components()` procedure, for the 'Neo4j Kernel' component."
                    + "Note: is overridden by the `internal.neo4j.custom_version` system property.")
    public static final Setting<String> custom_kernel_version =
            newBuilder("internal.dbms.custom_kernel_version", STRING, null).build();

    @Internal
    @Description(
            "Enables asynchronous commit and rollback of shard transactions. "
                    + "When enabled a graph shard will not wait for the result when committing or rolling back a property shard transaction. "
                    + "This means a performance improvement for short transactions that fetch only very little data from property shards.")
    public static final Setting<Boolean> spd_asynchronous_shard_transaction_close = newBuilder(
                    "internal.dbms.sharded_property_database.asynchronous_shard_transaction_close", BOOL, true)
            .build();

    @Internal
    @Description("Set the frequency and offset for reporting index usage statistics.")
    public static final Setting<Duration> async_index_drop_maintenance_interval = newBuilder(
                    "internal.dbms.index.async_index_drop_maintenance_interval", DURATION, ofMinutes(1))
            .addConstraint(resolution(ChronoUnit.SECONDS))
            .build();

    @Internal
    @Description("Allowlist of logging prefixes for libraries that bind to SLF4J")
    public static final Setting<List<String>> slf4j_class_prefixes = newBuilder(
                    "internal.server.logs.filter.slf4j_class_prefixes",
                    SettingValueParsers.listOf(STRING),
                    List.of("org.eclipse.jetty"))
            .immutable()
            .build();

    @Internal
    @Description("Do not create updates when the new property value is identical to the existing value. "
            + "No recording of these updates are preserved, prioritizing performance over correctness.")
    public static final Setting<Boolean> no_property_update_on_identical_value = newBuilder(
                    "internal.db.transaction.no_property_update_on_identical_value", BOOL, false)
            .build();

    @Internal
    @Description("Enables profiling of composite queries. Profiling of composite queries behaves differently "
            + "than in the case of the non-composite ones. The result of profiling is not returned in the form of "
            + "a profiled execution plan at the end of the query, but the profiling data are written to a file. "
            + "A file is created for each profiled query execution and the files are located, by default, in logs/profiles "
            + "directory. The location can be changed with 'internal.db.composite.query_profiles_output' setting.")
    public static final Setting<Boolean> composite_query_profiling_enabled = newBuilder(
                    "internal.db.composite.query_profiling_enabled", BOOL, false)
            .dynamic()
            .build();

    @Internal
    @Description("Output directory of composite query profiling output.")
    public static final Setting<Path> composite_query_profiles_output = newBuilder(
                    "internal.db.composite.query_profiles_output", PATH, Path.of("logs", "profiles"))
            .setDependency(GraphDatabaseSettings.neo4j_home)
            .dynamic()
            .build();

    @Internal
    @Description("The duration between detailed reporting events during an import process.")
    public static final Setting<Duration> import_detailed_reporting_interval = newBuilder(
                    "internal.db.import.detailed_reporting_interval", DURATION, Duration.ofMinutes(1))
            .addConstraint(resolution(ChronoUnit.SECONDS))
            .build();

    @Internal
    @Description("Allows the size of individual files when creating a split archive to be smaller than 1 GiB. "
            + "This is only for testing purposes and should not be used in production.")
    public static final Setting<Boolean> allow_small_split_archive_size = newBuilder(
                    "internal.db.backup.allow_small_split_file_size", BOOL, false)
            .build();

    @Internal
    @Description("Defines the level of parallelism employed when reading backup descriptions")
    public static final Setting<Integer> backup_description_reader_threads = newBuilder(
                    "internal.dbms.backup.description_reader_thread_count", INT, 8)
            .addConstraint(min(1))
            .build();

    @Internal
    @Description("Total in-memory byte budget for the cache in versioned relationship degree store.")
    public static final Setting<Long> versioned_degrees_cache_max_size = newBuilder(
                    "internal.db.block.versioned_degrees_cache_max_size", BYTES, mebiBytes(10))
            .addConstraint(min(kibiBytes(8)))
            .build();

    @Internal
    @Description(
            "Target size of one segment for the segmented store files. When set to 0, every "
                    + "store is a single file (classical behaviour). When set the store file is split into segment files of configured size. "
                    + " Segment 0 keeps the original file name (block.x1.db), additional segments use numeric suffixes (e.g. block.x1.db.1).")
    public static final Setting<Long> store_segment_size = newBuilder("internal.db.store.segment_size", BYTES, 0L)
            .addConstraint(any(is(0L), min(mebiBytes(16))))
            .build();

    @Internal
    @Description("Track store segments state changes. Only affects segmented stores.")
    public static final Setting<Boolean> store_segment_tracking =
            newBuilder("internal.db.store.segment_tracking", BOOL, true).build();

    @Internal
    @Description(
            "When inspecting or consuming backup chains, performs an incremental search over an increasing number of artifacts. "
                    + "Provides a performance improvement for directories containing many short backup chains, or a long continuous backup chain."
                    + "Only has an effect for object-storage-based filesystems, not on true local filesystems.")
    public static final Setting<Boolean> backup_chain_search_incremental_query_enabled = newBuilder(
                    "internal.dbms.backup.incremental_chain_search_enabled", BOOL, false)
            .build();

    @Internal
    @Description("Controls the increase to the number of artifacts searched upon each iteration. "
            + "A reasonable batch size is twice the expected number of artifacts per backup chain.")
    public static final Setting<Integer> backup_chain_search_incremental_query_batch_size = newBuilder(
                    "internal.dbms.backup.incremental_chain_search_query_batch_size", INT, 50)
            .addConstraint(min(1))
            .build();

    @Internal
    @Description("The size of the cache for holding recently accessed roots in the dense relationships store."
            + " Accepted values are: plain numbers, byte values e.g 10M, percentage of heap e.g. 1% or 'auto'"
            + " for an automatically chosen value, attempting to set the cache to an optimal size. "
            + "This cache is shared between all block format databases in the dbms.")
    public static final Setting<Long> dense_relationships_store_root_cache_size = newBuilder(
                    "internal.db.block.dense_relationships_store_root_cache_size",
                    new DenseRootCacheSizeSettingValueParser(),
                    DenseRootCacheSizeSettingValueParser.clampedPercentageOfHeap(1))
            .build();

    @Internal
    @Description("Feature toggle for license service procedures")
    public static final Setting<Boolean> license_management_enabled =
            newBuilder("internal.dbms.license.management_enabled", BOOL, false).build();

    @Internal
    @Description("Feature toggle for license token UDC")
    public static final Setting<Boolean> license_management_udc_enabled = newBuilder(
                    "internal.dbms.license.management_udc_enabled", BOOL, false)
            .addConstraint(valueDependency(List.of(true), license_management_enabled))
            .build();

    // TODO(license): Replace with server.directories.licenses
    @Internal
    @Description("Directory from which the server can load license tokens.")
    public static final Setting<Path> license_management_directory = newBuilder(
                    "internal.dbms.license.management_directory", PATH, Path.of("license"))
            .setDependency(GraphDatabaseSettings.neo4j_home)
            .build();

    public static HeapEstimatorCacheConfig extractCustomHeapEstimatorCacheConfig(Config config) {
        return new HeapEstimatorCacheConfig(
                config.get(GraphDatabaseInternalSettings.heap_estimator_cache_size_limit),
                config.get(GraphDatabaseInternalSettings.heap_estimator_cache_large_object_threshold));
    }
}
