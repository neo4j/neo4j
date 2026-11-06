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
package org.neo4j.kernel.impl.newapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.kernel.api.query.ExecutingQuery;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.NullLog;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class DefaultPooledCursorsTest extends DefaultPooledCursorsTestBase<ReadTestSupport> {
    @Override
    public ReadTestSupport newTestSupport() {
        return new ReadTestSupport();
    }

    @Test
    void shouldLogWarningWithoutKernelMarkerWhenLeakLoggingEnabled() {
        InternalLog log = mock(InternalLog.class);

        DefaultPooledCursors.reportLeakedCursors(false, true, log, "node: 1", "at transaction end");

        // Only the Neo4jLogMessage overload sets the KERNEL marker, so capturing a String asserts the marker is absent.
        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(log).warn(message.capture());
        assertThat(message.getValue())
                .contains("node: 1")
                .contains("at transaction end")
                .contains("track_cursor_close");
    }

    @Test
    void shouldStaySilentWhenLeakLoggingDisabled() {
        InternalLog log = mock(InternalLog.class);

        assertThatCode(() ->
                        DefaultPooledCursors.reportLeakedCursors(false, false, log, "node: 1", "at transaction end"))
                .doesNotThrowAnyException();
        verifyNoInteractions(log);
    }

    @Test
    void shouldThrowWhenLeakFailureEnabled() {
        InternalLog log = mock(InternalLog.class);

        assertThatThrownBy(() ->
                        DefaultPooledCursors.reportLeakedCursors(true, false, log, "node: 1", "at transaction end"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("node: 1")
                .hasMessageContaining("at transaction end")
                .hasMessageContaining("track_cursor_close");
        verifyNoInteractions(log);
    }

    @Test
    void shouldNameAllocatingQueryInLeakReport() {
        ExecutingQuery query = mock(ExecutingQuery.class);
        when(query.internalQueryId()).thenReturn(42L);
        when(query.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) RETURN n"));

        DefaultPooledCursors cursors = cursorsWith(
                Config.newBuilder()
                        .set(GraphDatabaseInternalSettings.fail_on_leaked_cursors, true)
                        .build(),
                () -> query);

        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        assertThatThrownBy(cursors::release)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("full access node label index: 1")
                .hasMessageContaining("(leaked by query-id 42: 'MATCH (n) RETURN n')");
    }

    @Test
    void shouldSkipLeakCheckEntirelyWhenNoLeakReportingIsEnabled() {
        ExecutingQuery query = mock(ExecutingQuery.class);
        InternalLog log = mock(InternalLog.class);

        DefaultPooledCursors cursors = cursorsWith(
                Config.newBuilder()
                        .set(GraphDatabaseInternalSettings.fail_on_leaked_cursors, false)
                        .build(),
                log,
                () -> query);

        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        assertThatCode(cursors::release).doesNotThrowAnyException();
        verifyNoInteractions(query);
        verifyNoInteractions(log);
    }

    @Test
    void shouldReportEachLeakingQueryWithItsCursorCount() {
        ExecutingQuery leakyQuery = mock(ExecutingQuery.class);
        when(leakyQuery.internalQueryId()).thenReturn(1L);
        when(leakyQuery.obfuscatedQueryText()).thenReturn(Optional.of("CALL test.leak()"));
        ExecutingQuery harmlessQuery = mock(ExecutingQuery.class);
        when(harmlessQuery.internalQueryId()).thenReturn(2L);
        when(harmlessQuery.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) RETURN n"));

        AtomicReference<ExecutingQuery> current = new AtomicReference<>(leakyQuery);
        InternalLog log = mock(InternalLog.class);
        DefaultCursorFactory cursorFactory = mock(DefaultCursorFactory.class);
        when(cursorFactory.fullAccessNodeLabelIndexCursor(any()))
                .thenReturn(mock(DefaultNodeLabelIndexCursor.class), mock(DefaultNodeLabelIndexCursor.class));
        DefaultPooledCursors cursors = new DefaultPooledCursors(
                mock(StorageReader.class),
                mock(StoreCursors.class),
                logOnlyConfig(),
                mock(StorageEngineIndexingBehaviour.class),
                false,
                cursorFactory,
                log,
                current::get);

        // The leaky query checks out a cursor and never returns it, then another query checks out another of the same
        // kind and also never returns it. Each cursor is tied to the query that checked it out, so the report gives a
        // per-query count rather than one best-effort query.
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        current.set(harmlessQuery);
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        cursors.release();

        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(log).warn(messages.capture());
        assertThat(messages.getValue())
                .contains("full access node label index: 2")
                .contains("query-id 1: 'CALL test.leak()' outstanding cursors: 1")
                .contains("query-id 2: 'MATCH (n) RETURN n' outstanding cursors: 1")
                .doesNotContain("at least one of");
    }

    @Test
    void shouldReportLeaksWithNoExecutingQueryAlongsideAttributedOnes() {
        ExecutingQuery query = mock(ExecutingQuery.class);
        when(query.internalQueryId()).thenReturn(1L);
        when(query.obfuscatedQueryText()).thenReturn(Optional.of("CALL test.leak()"));

        AtomicReference<ExecutingQuery> current = new AtomicReference<>(query);
        InternalLog log = mock(InternalLog.class);
        DefaultCursorFactory cursorFactory = mock(DefaultCursorFactory.class);
        when(cursorFactory.fullAccessNodeLabelIndexCursor(any()))
                .thenReturn(mock(DefaultNodeLabelIndexCursor.class), mock(DefaultNodeLabelIndexCursor.class));
        DefaultPooledCursors cursors = new DefaultPooledCursors(
                mock(StorageReader.class),
                mock(StoreCursors.class),
                logOnlyConfig(),
                mock(StorageEngineIndexingBehaviour.class),
                false,
                cursorFactory,
                log,
                current::get);

        // The first cursor is checked out by a query, the second with no executing query; only the first can be
        // attributed, so the second is counted separately.
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        current.set(null);
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        cursors.release();

        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(log).warn(messages.capture());
        assertThat(messages.getValue())
                .contains("full access node label index: 2")
                .contains("query-id 1: 'CALL test.leak()' outstanding cursors: 1")
                .contains("and 1 with no executing query");
    }

    @Test
    void shouldNotBlameQueryThatReturnedItsCursor() {
        ExecutingQuery leakyQuery = mock(ExecutingQuery.class);
        when(leakyQuery.internalQueryId()).thenReturn(1L);
        when(leakyQuery.obfuscatedQueryText()).thenReturn(Optional.of("CALL test.leak()"));
        ExecutingQuery harmlessQuery = mock(ExecutingQuery.class);
        when(harmlessQuery.internalQueryId()).thenReturn(2L);
        when(harmlessQuery.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) RETURN n"));
        ExecutingQuery laterQuery = mock(ExecutingQuery.class);
        when(laterQuery.internalQueryId()).thenReturn(3L);
        when(laterQuery.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (m) RETURN m"));

        AtomicReference<ExecutingQuery> current = new AtomicReference<>(leakyQuery);
        InternalLog log = mock(InternalLog.class);
        DefaultCursorFactory cursorFactory = mock(DefaultCursorFactory.class);
        AtomicReference<CursorPool<DefaultNodeLabelIndexCursor>> poolHolder = new AtomicReference<>();
        DefaultNodeLabelIndexCursor leakyCursor = mock(DefaultNodeLabelIndexCursor.class);
        DefaultNodeLabelIndexCursor harmlessCursor = mock(DefaultNodeLabelIndexCursor.class);
        AtomicReference<DefaultNodeLabelIndexCursor> nextCursor = new AtomicReference<>(leakyCursor);
        when(cursorFactory.fullAccessNodeLabelIndexCursor(any())).thenAnswer(invocation -> {
            poolHolder.set(invocation.getArgument(0));
            return nextCursor.getAndSet(harmlessCursor);
        });
        DefaultPooledCursors cursors = new DefaultPooledCursors(
                mock(StorageReader.class),
                mock(StoreCursors.class),
                logOnlyConfig(),
                mock(StorageEngineIndexingBehaviour.class),
                false,
                cursorFactory,
                log,
                current::get);

        // The leaky query leaks one cursor; the harmless query's cursor is returned to the pool; the later query then
        // reuses that pooled cursor via acquire() while the leaky cursor is still outstanding.
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        current.set(harmlessQuery);
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        poolHolder.get().accept(harmlessCursor);
        current.set(laterQuery);
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        cursors.release();

        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(log).warn(messages.capture());
        assertThat(messages.getValue())
                .contains("full access node label index: 2")
                .contains("query-id 1: 'CALL test.leak()' outstanding cursors: 1")
                .contains("query-id 3: 'MATCH (m) RETURN m' outstanding cursors: 1")
                .doesNotContain("query-id 2")
                .doesNotContain("at least one of");
    }

    @Test
    void shouldNameAllocatingQueryWhenTrackedCursorIsNotClosed() {
        ExecutingQuery query = mock(ExecutingQuery.class);
        when(query.internalQueryId()).thenReturn(7L);
        when(query.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) RETURN n"));

        DefaultPooledCursors cursors = cursorsWith(
                Config.newBuilder()
                        .set(GraphDatabaseInternalSettings.track_cursor_close, true)
                        .build(),
                () -> query);

        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);

        assertThatThrownBy(cursors::assertClosed)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was not closed!")
                .hasMessageContaining("Allocated by query-id 7: 'MATCH (n) RETURN n'");
    }

    @Test
    void shouldRenderQueryDescriptionWithoutRawTextFallback() {
        ExecutingQuery obscured = mock(ExecutingQuery.class);
        when(obscured.internalQueryId()).thenReturn(3L);
        when(obscured.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) WHERE n.x = '***' RETURN n"));

        ExecutingQuery unobscured = mock(ExecutingQuery.class);
        when(unobscured.internalQueryId()).thenReturn(4L);
        when(unobscured.obfuscatedQueryText()).thenReturn(Optional.empty());
        // rawQueryText is deliberately not stubbed: the description must not use it.

        assertThat(DefaultCursors.queryDescription(obscured))
                .isEqualTo("query-id 3: 'MATCH (n) WHERE n.x = '***' RETURN n'");
        assertThat(DefaultCursors.queryDescription(unobscured)).isEqualTo("query-id 4");
        assertThat(DefaultCursors.queryDescription(null)).isEqualTo("<no executing query>");
    }

    @Test
    void shouldReportOnlyQueryStillHoldingCursorWhenEarlierQueryReturned() {
        ExecutingQuery firstQuery = mock(ExecutingQuery.class);
        when(firstQuery.internalQueryId()).thenReturn(1L);
        when(firstQuery.obfuscatedQueryText()).thenReturn(Optional.of("CALL test.leak()"));
        ExecutingQuery secondQuery = mock(ExecutingQuery.class);
        when(secondQuery.internalQueryId()).thenReturn(2L);
        when(secondQuery.obfuscatedQueryText()).thenReturn(Optional.of("MATCH (n) RETURN n"));

        DefaultNodeLabelIndexCursor firstCursor = mock(DefaultNodeLabelIndexCursor.class);
        DefaultNodeLabelIndexCursor secondCursor = mock(DefaultNodeLabelIndexCursor.class);
        AtomicReference<CursorPool<DefaultNodeLabelIndexCursor>> poolHolder = new AtomicReference<>();
        AtomicReference<DefaultNodeLabelIndexCursor> nextCursor = new AtomicReference<>(firstCursor);
        DefaultCursorFactory cursorFactory = mock(DefaultCursorFactory.class);
        when(cursorFactory.fullAccessNodeLabelIndexCursor(any())).thenAnswer(invocation -> {
            poolHolder.set(invocation.getArgument(0));
            return nextCursor.getAndSet(secondCursor);
        });

        AtomicReference<ExecutingQuery> current = new AtomicReference<>(firstQuery);
        InternalLog log = mock(InternalLog.class);
        DefaultPooledCursors cursors = new DefaultPooledCursors(
                mock(StorageReader.class),
                mock(StoreCursors.class),
                logOnlyConfig(),
                mock(StorageEngineIndexingBehaviour.class),
                false,
                cursorFactory,
                log,
                current::get);

        // The first query checks out a cursor and never returns it; a second query checks out another of the same
        // kind; the first query then returns its cursor, leaving only the second query's cursor outstanding.
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        current.set(secondQuery);
        cursors.allocateFullAccessNodeLabelIndexCursor(NULL_CONTEXT);
        poolHolder.get().accept(firstCursor);

        cursors.release();

        // The first query returned its cursor, so only the second query still holds one and is reported.
        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(log).warn(messages.capture());
        assertThat(messages.getValue())
                .contains("full access node label index: 1")
                .contains("query-id 2: 'MATCH (n) RETURN n'")
                .doesNotContain("query-id 1");
    }

    private static Config logOnlyConfig() {
        return Config.newBuilder()
                .set(GraphDatabaseInternalSettings.log_leaked_cursors, true)
                .set(GraphDatabaseInternalSettings.fail_on_leaked_cursors, false)
                .build();
    }

    private static DefaultPooledCursors cursorsWith(Config config, Supplier<ExecutingQuery> executingQuery) {
        return cursorsWith(config, NullLog.getInstance(), executingQuery);
    }

    private static DefaultPooledCursors cursorsWith(
            Config config, InternalLog log, Supplier<ExecutingQuery> executingQuery) {
        DefaultCursorFactory cursorFactory = mock(DefaultCursorFactory.class);
        when(cursorFactory.fullAccessNodeLabelIndexCursor(any())).thenReturn(mock(DefaultNodeLabelIndexCursor.class));
        return new DefaultPooledCursors(
                mock(StorageReader.class),
                mock(StoreCursors.class),
                config,
                mock(StorageEngineIndexingBehaviour.class),
                false,
                cursorFactory,
                log,
                executingQuery);
    }
}
