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
package org.neo4j.dbms.database;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.dbms.database.DatabaseDetailsExtras.EMPTY;
import static org.neo4j.kernel.KernelVersion.DEFAULT_BOOTSTRAP_VERSION;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.dbms.database.TopologyInfoService.RequestedExtras;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.database.DatabaseId;
import org.neo4j.kernel.database.DatabaseIdFactory;
import org.neo4j.storageengine.api.ExternalStoreId;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;

class DefaultDatabaseDetailsExtrasProviderTest {
    private final DatabaseId databaseId = DatabaseIdFactory.from(UUID.randomUUID());
    private final StoreId storeId = new StoreId(1, 2, "engine", "format", 3, 4);
    private final ExternalStoreId externalStoreId = new ExternalStoreId(UUID.randomUUID());
    private final long lastCommittedTxId = 42;
    private final long lastAppendIndex = 44;
    private final DatabaseHosting hosting = mock(DatabaseHosting.class);
    private final Database database = mock(Database.class);
    private DatabaseHostingProvider<?> hostingProvider;
    private DefaultDatabaseDetailsExtrasProvider provider;

    @BeforeEach
    void setup() {
        //noinspection unchecked
        hostingProvider = mock(DatabaseHostingProvider.class);
        provider = new DefaultDatabaseDetailsExtrasProvider(hostingProvider);

        var logMetadataProvider = mock(LogMetadataProvider.class);
        var metadataProvider = mock(MetadataProvider.class);
        when(metadataProvider.getExternalStoreId()).thenReturn(externalStoreId);
        when(logMetadataProvider.getLastCommittedTransactionId()).thenReturn(lastCommittedTxId);
        when(logMetadataProvider.getLastCommittedBatch())
                .thenReturn(new AppendBatchInfo(
                        lastAppendIndex,
                        new LogPosition(5, 512),
                        UNKNOWN_CONSENSUS_INDEX,
                        UNKNOWN_CHECKSUM,
                        DEFAULT_BOOTSTRAP_VERSION));

        var dependencies = dependenciesOf(metadataProvider, logMetadataProvider);
        when(database.getStoreId()).thenReturn(storeId);
        when(database.isStarted()).thenReturn(true);
        var context = mock(DatabaseContext.class);
        when(context.database()).thenReturn(database);
        when(hosting.isStarted()).thenReturn(true);
        when(hosting.dependencies()).thenReturn(dependencies);
        when(hosting.databaseContext()).thenAnswer(args -> Optional.of(context));
        when(hostingProvider.hosting(databaseId)).thenAnswer(args -> Optional.of(hosting));
    }

    @Test
    void shouldReturnEmptyIfNothingRequested() {
        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.NONE);

        // then
        assertThat(result).isSameAs(EMPTY);
        verifyNoInteractions(hostingProvider);
    }

    @Test
    void shouldReturnEmptyIfDatabaseNotPresent() {
        // given
        when(hostingProvider.hosting(databaseId)).thenAnswer(args -> Optional.empty());

        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.ALL);

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.empty(), OptionalLong.empty(), Optional.empty(), Optional.empty()));
        verify(hostingProvider).hosting(databaseId);
    }

    @Test
    void shouldReturnIfStoreIdRequested() {
        // when
        var result = provider.extraDetails(databaseId, new RequestedExtras(false, true));

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.empty(),
                        OptionalLong.empty(),
                        Optional.of(storeId),
                        Optional.of(externalStoreId)));
        verify(hostingProvider).hosting(databaseId);
    }

    @Test
    void shouldReturnIfTransactionIdRequested() {
        // when
        var result = provider.extraDetails(databaseId, new RequestedExtras(true, false));

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.of(lastCommittedTxId),
                        OptionalLong.of(lastAppendIndex),
                        Optional.empty(),
                        Optional.empty()));
        verify(hostingProvider).hosting(databaseId);
    }

    @Test
    void shouldReturnKernelDatabaseDetailsBeforeHostingHasStarted() {
        // given a primary still replaying its raft log: the kernel database runs, the hosting is not started yet
        when(hosting.isStarted()).thenReturn(false);

        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.ALL);

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.of(lastCommittedTxId),
                        OptionalLong.of(lastAppendIndex),
                        Optional.of(storeId),
                        Optional.of(externalStoreId)));
    }

    @Test
    void shouldReturnEmptyIfKernelDatabaseNotStarted() {
        // given the hosting reports started, so only the kernel database can stop the lookup
        when(database.isStarted()).thenReturn(false);

        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.ALL);

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.empty(), OptionalLong.empty(), Optional.empty(), Optional.empty()));
    }

    @Test
    void shouldReturnEmptyIfHostingWithoutDatabaseNotStarted() {
        // given
        when(hosting.databaseContext()).thenAnswer(args -> Optional.empty());
        when(hosting.isStarted()).thenReturn(false);

        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.ALL);

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.empty(), OptionalLong.empty(), Optional.empty(), Optional.empty()));
    }

    @Test
    void shouldReturnHostingDetailsButNoStoreIdForHostingWithoutDatabase() {
        // given
        when(hosting.databaseContext()).thenAnswer(args -> Optional.empty());

        // when
        var result = provider.extraDetails(databaseId, RequestedExtras.ALL);

        // then
        assertThat(result)
                .isEqualTo(new DatabaseDetailsExtras(
                        OptionalLong.of(lastCommittedTxId),
                        OptionalLong.of(lastAppendIndex),
                        Optional.empty(),
                        Optional.of(externalStoreId)));
    }
}
