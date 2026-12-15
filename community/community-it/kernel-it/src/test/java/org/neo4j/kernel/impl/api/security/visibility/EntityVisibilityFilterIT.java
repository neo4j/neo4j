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
package org.neo4j.kernel.impl.api.security.visibility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.graphdb.Result;
import org.neo4j.graphdb.Transaction;
import org.neo4j.internal.kernel.api.connectioninfo.ClientConnectionInfo;
import org.neo4j.internal.kernel.api.security.AbstractSecurityLog;
import org.neo4j.internal.kernel.api.security.AuthSubject;
import org.neo4j.internal.kernel.api.security.AuthenticationResult;
import org.neo4j.internal.kernel.api.security.LoginContext;
import org.neo4j.internal.kernel.api.security.SecurityContext;
import org.neo4j.internal.kernel.api.security.StaticAccessMode;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.fs.UncloseableDelegatingFileSystemAbstraction;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.database.PrivilegeDatabaseReference;
import org.neo4j.kernel.impl.coreapi.InternalTransaction;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

/**
 * End-to-end tests of the entity visibility filter, on the block format (the default) and on the record format.
 *
 * <p>Graph, with each entity's {@code team}:
 * <pre>
 *   (p1:Person ALL)     -[r1 ALL]->     (d1:Doc ALL, title a)
 *   (p1)                -[r2 ALL]->     (d2:Doc FINANCE, title b)
 *   (p2:Person FINANCE) -[r3 FINANCE]-> (d2)
 *   (p1)                -[r4 FINANCE]-> (d4:Doc no team = ALL, title a)
 *                                       (d3:Doc BOARD, title a)
 * </pre>
 * bob is in team ALL, alice in ALL and FINANCE, carol in none; "admin" and embedded callers are not
 * filtered.
 */
@EphemeralTestDirectoryExtension
class EntityVisibilityFilterIT {
    @Inject
    private EphemeralFileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    private DatabaseManagementService dbms;
    private GraphDatabaseAPI db;

    @AfterEach
    void tearDown() {
        if (dbms != null) {
            dbms.shutdown();
        }
    }

    private void start(String format, String filter, boolean securityAwarePlanner) {
        start(format, filter, securityAwarePlanner, fs);
    }

    private void start(
            String format, String filter, boolean securityAwarePlanner, EphemeralFileSystemAbstraction fileSystem) {
        Path home = directory.homePath();
        dbms = new TestDatabaseManagementServiceBuilder(home)
                .setFileSystem(new UncloseableDelegatingFileSystemAbstraction(fileSystem))
                .setConfig(db_format, format)
                .setConfig(VisibilityFilterSettings.visibility_filter, filter)
                .setConfig(
                        GraphDatabaseInternalSettings.security_aware_planner_ast_predicate_inserter_enabled,
                        securityAwarePlanner)
                .build();
        db = (GraphDatabaseAPI) dbms.database(DEFAULT_DATABASE_NAME);
    }

    private void restart(String format, String filter) {
        dbms.shutdown();
        start(format, filter, false);
    }

    private void createGraph() {
        write("CREATE RANGE INDEX doc_title FOR (d:Doc) ON (d.title)");
        write("""
                CREATE (p1:Person {name: 'p1', team: 'ALL'}),
                       (p2:Person {name: 'p2', team: 'FINANCE'}),
                       (d1:Doc {name: 'd1', title: 'a', team: 'ALL'}),
                       (d2:Doc {name: 'd2', title: 'b', team: 'FINANCE'}),
                       (d3:Doc {name: 'd3', title: 'a', team: 'BOARD'}),
                       (d4:Doc {name: 'd4', title: 'a'}),
                       (p1)-[:WROTE {name: 'r1', team: 'ALL'}]->(d1),
                       (p1)-[:WROTE {name: 'r2', team: 'ALL'}]->(d2),
                       (p2)-[:WROTE {name: 'r3', team: 'FINANCE'}]->(d2),
                       (p1)-[:WROTE {name: 'r4', team: 'FINANCE'}]->(d4)
                """);
    }

    // ---- Reads ----------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void everyReadPathAppliesTheFilter(String format) {
        start(format, "test-team", false);
        createGraph();
        assertReads();
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void securityAwarePlannerDoesNotBypassTheFilter(String format) {
        start(format, "test-team", true);
        createGraph();
        assertReads();
    }

    private void assertReads() {
        // all-nodes scan, label scan, count store, index seek, by-property scan
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
        assertThat(count("alice", "MATCH (n) RETURN count(n) AS c")).isEqualTo(5);
        assertThat(count("carol", "MATCH (n) RETURN count(n) AS c")).isEqualTo(0);
        assertThat(count("admin", "MATCH (n) RETURN count(n) AS c")).isEqualTo(6);

        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(2);
        assertThat(count("alice", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(3);
        assertThat(count("admin", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(4);

        assertThat(names("bob", "MATCH (n:Doc) RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d1,d4");
        assertThat(names("alice", "MATCH (n:Doc) RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d1,d2,d4");
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title = 'a' RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d1,d4");
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title >= 'a' RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d1,d4");
        assertThat(names("alice", "MATCH (n:Doc) WHERE n.title = 'b' RETURN n.name AS name"))
                .isEqualTo("d2");
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title = 'b' RETURN n.name AS name"))
                .isEqualTo("");
        assertThat(names("bob", "MATCH (n) WHERE n.team = 'FINANCE' RETURN n.name AS name"))
                .isEqualTo("");

        // relationships: a relationship is visible only if it and both its endpoints are
        assertThat(names("bob", "MATCH ()-[r]->() RETURN r.name AS name ORDER BY name"))
                .isEqualTo("r1");
        assertThat(names("alice", "MATCH ()-[r]->() RETURN r.name AS name ORDER BY name"))
                .isEqualTo("r1,r2,r3,r4");
        assertThat(count("bob", "MATCH ()-[r:WROTE]->() RETURN count(r) AS c")).isEqualTo(1);
        assertThat(count("bob", "MATCH (:Person)-[r]->(:Doc) RETURN count(r) AS c"))
                .isEqualTo(1);
        assertThat(count("alice", "MATCH ()-[r:WROTE]->() RETURN count(r) AS c"))
                .isEqualTo(4);
        assertThat(count("bob", "MATCH (p {name: 'p1'})-->(d) RETURN count(d) AS c"))
                .isEqualTo(1);
        assertThat(count("bob", "MATCH (p {name: 'p1'}) RETURN COUNT { (p)-->() } AS c"))
                .isEqualTo(1);
        assertThat(count("alice", "MATCH (p {name: 'p1'}) RETURN COUNT { (p)-->() } AS c"))
                .isEqualTo(3);
        assertThat(count("admin", "MATCH ()-[r:WROTE]->() RETURN count(r) AS c"))
                .isEqualTo(4);

        // paths do not go through hidden nodes
        assertThat(count("bob", "MATCH p = (:Person)-[*]-(:Person) RETURN count(p) AS c"))
                .isEqualTo(0);
        assertThat(count("alice", "MATCH p = (:Person {name: 'p1'})-[*]-(:Person {name: 'p2'}) RETURN count(p) AS c"))
                .isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void classesAreDecidedOncePerClassNotPerEntity(String format) {
        start(format, "test-team", false);
        createGraph();
        write(
                "UNWIND range(1, 1000) AS i CREATE (:Doc {name: 'bulk', team: CASE i % 2 WHEN 0 THEN 'ALL' ELSE 'FINANCE' END})");
        TeamFilterFactory.ACCEPT_CALLS.set(0);
        TeamFilterFactory.ACCEPT_CLASS_CALLS.set(0);

        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(502);
        assertThat(count("bob", "MATCH (n:Doc) WHERE n.name = 'bulk' RETURN count(n) AS c"))
                .isEqualTo(500);
        assertThat(count("bob", "MATCH (n) WHERE n.name STARTS WITH 'b' RETURN count(n) AS c"))
                .isEqualTo(500);

        assertThat(TeamFilterFactory.ACCEPT_CALLS.get()).isZero();
        // three classes (ALL, FINANCE, BOARD), at most once each per transaction
        assertThat(TeamFilterFactory.ACCEPT_CLASS_CALLS.get()).isLessThanOrEqualTo(9);
    }

    // ---- Writes keep the class store in step ----------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void classStoreFollowsCommittedChanges(String format) {
        start(format, "test-team", false);
        createGraph();
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(2);

        write("MATCH (n {name: 'd2'}) SET n.team = 'ALL'");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(3);
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title = 'b' RETURN n.name AS name"))
                .isEqualTo("d2");

        write("MATCH (n {name: 'd1'}) SET n.team = 'BOARD'");
        assertThat(names("bob", "MATCH (n:Doc) RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d2,d4");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(2);

        write("MATCH (n {name: 'd4'}) DETACH DELETE n");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(1);
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(2);

        write("MATCH (n {name: 'd2'}) REMOVE n.team SET n:Archived");
        assertThat(count("bob", "MATCH (n:Archived) RETURN count(n) AS c")).isEqualTo(1);

        write("MATCH (n {name: 'd3'}) SET n.team = 42"); // not a string: invalid, hidden from all
        assertThat(count("alice", "MATCH (n {name: 'd3'}) RETURN count(n) AS c"))
                .isEqualTo(0);
        assertThat(count("admin", "MATCH (n {name: 'd3'}) RETURN count(n) AS c"))
                .isEqualTo(1);

        // a rolled back change leaves the class as it was
        try (Transaction tx = db.beginTx()) {
            tx.execute("MATCH (n {name: 'd2'}) SET n.team = 'BOARD'")
                    .close();
            tx.rollback();
        }
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void ownUncommittedChangesAreDecidedFromProperties(String format) {
        start(format, "test-team", false);
        createGraph();
        try (InternalTransaction tx = db.beginTransaction(KernelTransaction.Type.EXPLICIT, user("bob"))) {
            tx.execute("CREATE (:Doc {name: 'mine'})").close();
            assertThat(tx.execute("MATCH (n:Doc) RETURN count(n) AS c")
                            .columnAs("c")
                            .next())
                    .isEqualTo(3L);
            tx.commit();
        }
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(3);
        assertThat(count("alice", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(4);
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void filteredCallersCannotChangeWhoSeesAnEntity(String format) {
        start(format, "test-team", false);
        createGraph();
        assertThatThrownBy(() -> write("bob", "MATCH (n {name: 'd1'}) SET n.team = 'BOARD'"))
                .hasMessageContaining("team");
        assertThatThrownBy(() -> write("alice", "MATCH (n {name: 'd2'}) REMOVE n.team"))
                .hasMessageContaining("team");
        assertThatThrownBy(() -> write("bob", "CREATE (:Doc {team: 'FINANCE'})"))
                .hasMessageContaining("team");
        assertThatThrownBy(() -> write("bob", "MATCH (n {name: 'd1'}) REMOVE n:Doc"))
                .isInstanceOf(RuntimeException.class);
        // unfiltered callers may
        write("admin", "MATCH (n {name: 'd1'}) SET n.team = 'FINANCE'");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(1);
    }

    // ---- Durability -----------------------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void classStoreSurvivesRestartAndIsRebuiltAfterACrash(String format) throws Exception {
        start(format, "test-team", false);
        createGraph();
        write("MATCH (n {name: 'd2'}) SET n.team = 'ALL'");
        restart(format, "test-team");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(3);
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title = 'b' RETURN n.name AS name"))
                .isEqualTo("d2");

        // crash: the file system as it is now, without a clean shutdown
        write("MATCH (n {name: 'd1'}) SET n.team = 'BOARD'");
        EphemeralFileSystemAbstraction crashed = fs.snapshot();
        dbms.shutdown();
        start(format, "test-team", false, crashed);
        assertThat(names("bob", "MATCH (n:Doc) RETURN n.name AS name ORDER BY name"))
                .isEqualTo("d2,d4");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(2);
        dbms.shutdown();
        dbms = null;
        crashed.close();
    }

    // ---- General contract -----------------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void generalContractFilterSeesEveryProperty(String format) {
        start(format, "test-any-property", false);
        write("CREATE (:Doc {name: 'x'}), (:Doc {name: 'y', note: 'redacted'}), (:Doc {name: 'z', other: 'redacted'})");
        write(
                "MATCH (x {name: 'x'}), (y {name: 'y'}) CREATE (x)-[:REF {name: 'r', why: 'redacted'}]->(y), (x)-[:REF {name: 's'}]->(x)");
        assertThat(names("bob", "MATCH (n:Doc) RETURN n.name AS name ORDER BY name"))
                .isEqualTo("x");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(1);
        assertThat(names("bob", "MATCH ()-[r]->() RETURN r.name AS name")).isEqualTo("s");
        assertThat(count("alice", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(3);
        assertThatThrownBy(() -> write("bob", "MATCH (n {name: 'x'}) SET n.note = 'redacted'"))
                .hasMessageContaining("note");
    }

    // ---- Bindings managed by procedures --------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void procedureBindingAppliesAndSurvivesRestart(String format) {
        start(format, "", false);
        createGraph();
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(6);
        assertThat(names("admin", "CALL db.visibility.show() YIELD filter RETURN filter AS name"))
                .isEqualTo("");

        assertThat(names(
                        "admin",
                        "CALL db.visibility.bind('test-team') YIELD classes, declaredNodeInputs "
                                + "RETURN toString(classes) + ' ' + declaredNodeInputs[0] AS name"))
                .isEqualTo("3 team");
        assertReads();
        assertThat(names(
                        "admin",
                        "CALL db.visibility.show() YIELD filter, classStore "
                                + "RETURN filter + ' ' + toString(classStore) AS name"))
                .isEqualTo("test-team true");

        restart(format, ""); // the binding is kept by the database, not by the setting
        assertReads();

        write("CALL db.visibility.unbind()");
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(6);
        restart(format, "");
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(6);
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void rebindingReadsTheNewDeclarationAndRebuildsTheClassStore(String format) {
        start(format, "test-team", false);
        createGraph();
        write("MATCH (n) SET n.group = 'ALL'");
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(3);

        assertThat(names(
                        "admin",
                        "CALL db.visibility.bind('test-team', {property: 'group'}) "
                                + "YIELD declaredNodeInputs RETURN declaredNodeInputs[0] AS name"))
                .isEqualTo("group");
        assertThat(count("bob", "MATCH (n) RETURN count(n) AS c")).isEqualTo(6);
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(4);

        // the rebuilt class store follows later commits, and the new input is write protected
        write("CREATE (:Doc {name: 'x', group: 'FINANCE'})");
        assertThat(count("bob", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(4);
        assertThat(count("alice", "MATCH (n:Doc) RETURN count(n) AS c")).isEqualTo(5);
        assertThat(names("bob", "MATCH (n:Doc) WHERE n.title = 'b' RETURN n.name AS name"))
                .isEqualTo("d2");
        assertThatThrownBy(() -> write("alice", "MATCH (n:Doc {name: 'd1'}) SET n.group = 'FINANCE'"))
                .hasMessageContaining("group");
        // the old input is an ordinary property now
        write("alice", "MATCH (n:Doc {name: 'd1'}) SET n.team = 'BOARD'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"block", "aligned"})
    void invalidBindingsAreRefusedAndKeepTheOldBinding(String format) {
        start(format, "test-team", false);
        createGraph();

        // an administrator's declaration that does not match the filter's
        assertThatThrownBy(
                        () -> write("CALL db.visibility.bind('test-team', {declaredNodeInputs: ['group']})"))
                .hasMessageContaining("declaredNodeInputs");
        // a filter that is not installed
        assertThatThrownBy(() -> write("CALL db.visibility.bind('no-such-filter')"))
                .hasMessageContaining("no-such-filter");
        // a caller the filter restricts may not rebind or unbind it
        assertThatThrownBy(() -> write("bob", "CALL db.visibility.bind('test-any-property')"))
                .hasMessageContaining("may not change it");
        assertThatThrownBy(() -> write("bob", "CALL db.visibility.unbind()")).hasMessageContaining("may not change it");

        assertReads();
        // a matching declaration is accepted
        write("CALL db.visibility.bind('test-team', "
                + "{declaredNodeInputs: ['team'], declaredRelationshipInputs: ['team']})");
        assertReads();
    }

    // ---- Helpers --------------------------------------------------------------------------------------------------

    private long count(String user, String query) {
        try (InternalTransaction tx = db.beginTransaction(KernelTransaction.Type.EXPLICIT, user(user));
                Result result = tx.execute(query)) {
            return ((Number) result.columnAs("c").next()).longValue();
        }
    }

    private String names(String user, String query) {
        StringBuilder names = new StringBuilder();
        try (InternalTransaction tx = db.beginTransaction(KernelTransaction.Type.EXPLICIT, user(user));
                Result result = tx.execute(query)) {
            result.forEachRemaining(row -> {
                if (!names.isEmpty()) {
                    names.append(',');
                }
                names.append(row.get("name"));
            });
        }
        return names.toString();
    }

    private void write(String query) {
        try (Transaction tx = db.beginTx()) {
            tx.execute(query).close();
            tx.commit();
        }
    }

    private void write(String user, String query) {
        try (InternalTransaction tx = db.beginTransaction(KernelTransaction.Type.EXPLICIT, user(user))) {
            tx.execute(query, Map.of()).close();
            tx.commit();
        }
    }

    private static LoginContext user(String name) {
        AuthSubject subject = new AuthSubject() {
            @Override
            public AuthenticationResult getAuthenticationResult() {
                return AuthenticationResult.SUCCESS;
            }

            @Override
            public boolean hasUsername(String username) {
                return name.equals(username);
            }

            @Override
            public String executingUser() {
                return name;
            }
        };
        return new LoginContext(subject, ClientConnectionInfo.EMBEDDED_CONNECTION) {
            @Override
            public SecurityContext authorize(
                    IdLookup idLookup,
                    PrivilegeDatabaseReference dbReference,
                    AbstractSecurityLog securityLog,
                    long timeOfEvaluationMillis) {
                return new SecurityContext(subject, StaticAccessMode.FULL, connectionInfo(), dbReference.name());
            }
        };
    }
}
