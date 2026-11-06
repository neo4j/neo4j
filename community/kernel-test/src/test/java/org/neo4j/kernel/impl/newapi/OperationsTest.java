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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.function.Suppliers.singleton;
import static org.neo4j.internal.kernel.api.connectioninfo.ClientConnectionInfo.EMBEDDED_CONNECTION;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.existsForLabel;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.lock.LockTracer.NONE;
import static org.neo4j.logging.SecurityLogHelper.line;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.values.storable.Values.intValue;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.DbmsRuntimeVersionProvider;
import org.neo4j.graphdb.security.AuthorizationViolationException;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.kernel.api.EntityLocks;
import org.neo4j.internal.kernel.api.PropertyCursor;
import org.neo4j.internal.kernel.api.QueryContext;
import org.neo4j.internal.kernel.api.Write;
import org.neo4j.internal.kernel.api.connectioninfo.ClientConnectionInfo;
import org.neo4j.internal.kernel.api.exceptions.EntityNotFoundException;
import org.neo4j.internal.kernel.api.helpers.StubCursorFactory;
import org.neo4j.internal.kernel.api.helpers.StubNodeCursor;
import org.neo4j.internal.kernel.api.helpers.StubRead;
import org.neo4j.internal.kernel.api.helpers.StubRelationshipCursor;
import org.neo4j.internal.kernel.api.helpers.TestRelationshipChain;
import org.neo4j.internal.kernel.api.security.AccessMode;
import org.neo4j.internal.kernel.api.security.CommunitySecurityLog;
import org.neo4j.internal.kernel.api.security.SecurityAuthorizationHandler;
import org.neo4j.internal.kernel.api.security.SecurityContext;
import org.neo4j.internal.kernel.api.security.StaticAccessMode;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexProviderDescriptor;
import org.neo4j.internal.schema.LabelSchemaDescriptor;
import org.neo4j.internal.schema.NodeLabelExistenceSchemaDescriptor;
import org.neo4j.internal.schema.RelationshipEndpointLabelSchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptorImplementation;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.SchemaState;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.internal.schema.constraints.ExistenceConstraintDescriptor;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.AssertOpen;
import org.neo4j.kernel.api.exceptions.schema.DropConstraintFailureException;
import org.neo4j.kernel.api.index.IndexProvider;
import org.neo4j.kernel.api.txstate.TransactionState;
import org.neo4j.kernel.impl.api.KernelTransactionImplementation;
import org.neo4j.kernel.impl.api.index.IndexingService;
import org.neo4j.kernel.impl.api.index.stats.IndexStatisticsStore;
import org.neo4j.kernel.impl.api.state.ConstraintIndexCreator;
import org.neo4j.kernel.impl.api.state.TxState;
import org.neo4j.kernel.impl.constraints.ConstraintSemantics;
import org.neo4j.kernel.impl.locking.LockManager;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceType;
import org.neo4j.logging.FormattedLogFormat;
import org.neo4j.logging.Level;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.logging.SecurityLogHelper;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.OntologyNotSupportedException;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageLocks;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageSchemaReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.TransactionStateBehaviour;
import org.neo4j.test.LatestVersions;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenHolder;
import org.opentest4j.AssertionFailedError;

abstract class OperationsTest {
    protected static final int TOKEN_INDEX_RESOURCE_ID = Integer.MAX_VALUE;

    protected final KernelTransactionImplementation transaction = mock(KernelTransactionImplementation.class);
    protected Operations operations;
    protected final LockManager.Client locks = mock(LockManager.Client.class);
    protected final Write write = mock(Write.class);
    protected InOrder order;
    protected FullAccessNodeCursor nodeCursor;
    protected FullAccessPropertyCursor propertyCursor;
    protected DefaultRelationshipScanCursor relationshipCursor;
    protected AmbientCursors ambientCursors;
    protected TransactionState txState;
    protected KernelRead kernelRead;
    protected KernelSchemaRead kernelSchemaRead;
    protected final LabelSchemaDescriptor schema = SchemaDescriptors.forLabel(123, 456);
    protected StorageReader storageReader;
    protected StorageSchemaReader storageReaderSnapshot;
    protected ConstraintIndexCreator constraintIndexCreator;
    protected IndexingService indexingService;
    protected TokenHolders tokenHolders;
    protected CommandCreationContext creationContext;
    protected SecurityLogHelper logHelper;
    protected CommunitySecurityLog securityLog;
    protected StorageLocks storageLocks;
    protected static final String DB_NAME = "db.test";
    private StoreCursors storeCursors;
    private KernelVersion kernelVersion = LatestVersions.LATEST_KERNEL_VERSION_PROVIDER.kernelVersion();
    private boolean supportsOntology;

    abstract FormattedLogFormat getFormat();

    @BeforeEach
    void setUp() throws Exception {
        TxState realTxState = new TxState();
        txState = Mockito.spy(realTxState);
        storeCursors = mock(StoreCursors.class);
        when(transaction.getReasonIfTerminated()).thenReturn(Optional.empty());
        when(transaction.lockClient()).thenReturn(locks);
        when(transaction.dataWrite()).thenReturn(write);
        when(transaction.isOpen()).thenReturn(true);
        when(transaction.lockTracer()).thenReturn(LockTracer.NONE);
        when(transaction.txState()).thenReturn(txState);
        when(transaction.storeCursors()).thenReturn(storeCursors);
        when(transaction.securityContext())
                .thenReturn(SecurityContext.authDisabled(StaticAccessMode.FULL, EMBEDDED_CONNECTION, DB_NAME));
        logHelper = new SecurityLogHelper(getFormat());
        securityLog = new CommunitySecurityLog(logHelper.getLogProvider().getLog(this.getClass()));
        when(transaction.securityAuthorizationHandler()).thenReturn(new SecurityAuthorizationHandler(securityLog));

        DefaultPooledCursors cursors = mock(DefaultPooledCursors.class);
        nodeCursor = mock(FullAccessNodeCursor.class);
        propertyCursor = mock(FullAccessPropertyCursor.class);
        relationshipCursor = mock(FullAccessRelationshipScanCursor.class);
        ambientCursors = mock(AmbientCursors.class);
        when(ambientCursors.localNodeCursor()).thenReturn(nodeCursor);
        when(ambientCursors.localPropertyCursor()).thenReturn(propertyCursor);
        when(ambientCursors.localRelationshipCursor()).thenReturn(relationshipCursor);
        when(cursors.createAmbientCursors(any())).thenReturn(ambientCursors);
        // constraint enforcement allocates short-lived full-access cursors straight from the pool
        when(cursors.allocateFullAccessNodeCursor(any(), any())).thenReturn(nodeCursor);
        when(cursors.allocateFullAccessPropertyCursor(any(), any())).thenReturn(propertyCursor);
        when(cursors.allocateFullAccessRelationshipScanCursor(any(), any())).thenReturn(relationshipCursor);
        StorageEngine engine = mock(StorageEngine.class);
        storageReader = mock(StorageReader.class);
        storageReaderSnapshot = mock(StorageSchemaReader.class);
        when(storageReader.nodeExists(anyLong(), any())).thenReturn(true);
        when(storageReader.constraintsGetForLabel(anyInt())).thenReturn(Collections.emptyIterator());
        when(storageReader.constraintsGetAll()).thenReturn(Collections.emptyIterator());
        when(storageReader.constraintsGetForSchema(any())).thenReturn(Collections.emptyIterator());
        when(storageReader.constraintsGetForRelationshipType(anyInt())).thenReturn(Collections.emptyIterator());
        when(storageReader.schemaSnapshot()).thenReturn(storageReaderSnapshot);
        when(engine.newReader()).thenReturn(storageReader);
        when(engine.createStorageCursors(any())).thenReturn(storeCursors);
        indexingService = mock(IndexingService.class);
        storageLocks = mock(StorageLocks.class);
        tokenHolders = mockedTokenHolders();
        var kernelToken = new KernelToken(
                storageReader, creationContext, transaction, tokenHolders, NullLogProvider.getInstance());
        EntityLocks entityLocks = new EntityLocks(storageLocks, singleton(NONE), locks, () -> {});
        kernelSchemaRead = new KernelSchemaRead(
                mock(SchemaState.class),
                mock(IndexStatisticsStore.class),
                storageReader,
                entityLocks,
                transaction,
                indexingService,
                mock(AssertOpen.class),
                () -> StaticAccessMode.FULL);
        kernelRead = new KernelRead(
                storageReader,
                kernelToken,
                cursors,
                transaction.storeCursors(),
                entityLocks,
                mock(QueryContext.class),
                transaction,
                kernelSchemaRead,
                indexingService,
                INSTANCE,
                false,
                mock(AssertOpen.class),
                transaction.securityAuthorizationHandler(),
                transaction::securityContext,
                () -> StaticAccessMode.FULL,
                false,
                NullLogProvider.getInstance());
        constraintIndexCreator = mock(ConstraintIndexCreator.class);
        creationContext = mock(CommandCreationContext.class);

        IndexProvider fulltextProvider = mock(IndexProvider.class);
        when(fulltextProvider.getProviderDescriptor()).thenReturn(AllIndexProviderDescriptors.FULLTEXT_V2_DESCRIPTOR);
        when(fulltextProvider.getMinimumRequiredVersion()).thenReturn(KernelVersion.EARLIEST);
        IndexProvider rangeProvider = mock(IndexProvider.class);
        when(rangeProvider.getProviderDescriptor()).thenReturn(AllIndexProviderDescriptors.RANGE_DESCRIPTOR);
        when(rangeProvider.getMinimumRequiredVersion())
                .thenReturn(KernelVersion.VERSION_RANGE_POINT_TEXT_INDEXES_ARE_INTRODUCED);
        IndexProvider provider = mock(IndexProvider.class);
        IndexProviderDescriptor providerDescriptor = new IndexProviderDescriptor("provider", "1.0");
        when(provider.getProviderDescriptor()).thenReturn(providerDescriptor);
        when(provider.getMinimumRequiredVersion()).thenReturn(KernelVersion.EARLIEST);

        var indexingService = mock(IndexingService.class);
        when(indexingService.getFulltextProvider()).thenAnswer(inv -> fulltextProvider.getProviderDescriptor());
        when(indexingService.getDefaultProvider()).thenAnswer(inv -> rangeProvider.getProviderDescriptor());
        when(indexingService.validateIndexPrototype(any(IndexPrototype.class))).thenAnswer(i -> i.getArguments()[0]);
        List.of(fulltextProvider, rangeProvider, provider).forEach(indexProvider -> {
            IndexProviderDescriptor descriptor = indexProvider.getProviderDescriptor();
            String name = descriptor.name();
            when(indexingService.indexProviderByName(name)).thenReturn(descriptor);
            when(indexingService.getIndexProvider(descriptor)).thenReturn(indexProvider);
        });
        when(indexingService.completeConfiguration(any())).thenAnswer(inv -> inv.getArgument(0));

        operations = new Operations(
                kernelRead,
                storageReader,
                mock(IndexTxStateUpdater.class),
                creationContext,
                mock(DbmsRuntimeVersionProvider.class),
                () -> kernelVersion,
                storageLocks,
                transaction,
                kernelSchemaRead,
                kernelToken,
                cursors,
                constraintIndexCreator,
                mock(ConstraintSemantics.class),
                indexingService,
                Config.defaults(),
                INSTANCE,
                () -> StaticAccessMode.FULL,
                new TransactionStateBehaviour() {
                    @Override
                    public boolean keepMetaDataForDeletedRelationship() {
                        return false;
                    }

                    @Override
                    public boolean useIndexCommands() {
                        return false;
                    }

                    @Override
                    public boolean supportsOntology() {
                        return supportsOntology;
                    }
                },
                mock(JobScheduler.class));
        operations.initialize(NULL_CONTEXT);

        this.order = inOrder(locks, txState, storageReader, storageReaderSnapshot, creationContext, storageLocks);
    }

    @AfterEach
    void tearDown() {
        operations.release();
    }

    @Test
    void releasePropagatesAmbientCursorCloseFailure() {
        doThrow(new RuntimeException("close failed"))
                .doNothing()
                .when(ambientCursors)
                .close();

        assertThatThrownBy(operations::release).isInstanceOf(RuntimeException.class);

        verify(ambientCursors).close();
    }

    @Test
    void nodeAddLabelShouldFailReadOnly() throws Exception {
        String message = runForSecurityLevel(() -> operations.nodeAddLabel(1L, 2), StaticAccessMode.READ, false);
        String expected = String.format(
                "Set label for label 'Label' on database '%s' is not allowed for AUTH_DISABLED with READ.", DB_NAME);
        assertThat(message).contains(expected);
        logHelper
                .assertLog(getFormat())
                .containsOrdered(line().level(Level.ERROR)
                        .database(DB_NAME)
                        .source(ClientConnectionInfo.EMBEDDED_CONNECTION.asConnectionDetails())
                        .message(expected)
                        .errorInfo(Map.of("GQLSTATUS", "42NFF")));
    }

    @Test
    void nodeAddLabelShouldFailAccess() throws Exception {
        String message = runForSecurityLevel(() -> operations.nodeAddLabel(1L, 2), StaticAccessMode.ACCESS, false);
        String expected = String.format(
                "Set label for label 'Label' on database '%s' is not allowed for AUTH_DISABLED with ACCESS.", DB_NAME);
        assertThat(message).contains(expected);
        logHelper
                .assertLog(getFormat())
                .containsOrdered(line().level(Level.ERROR)
                        .database(DB_NAME)
                        .source(ClientConnectionInfo.EMBEDDED_CONNECTION.asConnectionDetails())
                        .message(expected)
                        .errorInfo(Map.of("GQLSTATUS", "42NFF")));
    }

    @Test
    void nodeRemoveLabelShouldFailReadOnly() throws Exception {
        String message = runForSecurityLevel(() -> operations.nodeRemoveLabel(1L, 3), StaticAccessMode.READ, false);
        String expected = String.format(
                "Remove label for label 'Label' on database '%s' is not allowed for AUTH_DISABLED with READ.", DB_NAME);
        assertThat(message).contains(expected);
        logHelper
                .assertLog(getFormat())
                .containsOrdered(line().level(Level.ERROR)
                        .database(DB_NAME)
                        .source(ClientConnectionInfo.EMBEDDED_CONNECTION.asConnectionDetails())
                        .message(expected)
                        .errorInfo(Map.of("GQLSTATUS", "42NFF")));
    }

    @Test
    void nodeRemoveLabelShouldFailAccess() throws Exception {
        String message = runForSecurityLevel(() -> operations.nodeRemoveLabel(1L, 3), StaticAccessMode.ACCESS, false);
        String expected = String.format(
                "Remove label for label 'Label' on database '%s' is not allowed for AUTH_DISABLED with ACCESS.",
                DB_NAME);
        assertThat(message).contains(expected);
        logHelper
                .assertLog(getFormat())
                .containsOrdered(line().level(Level.ERROR)
                        .database(DB_NAME)
                        .source(ClientConnectionInfo.EMBEDDED_CONNECTION.asConnectionDetails())
                        .message(expected)
                        .errorInfo(Map.of("GQLSTATUS", "42NFF")));
    }

    @Test
    void nodeApplyChangesShouldLockNodeAndLabels() throws Exception {
        // given
        when(nodeCursor.next()).thenReturn(true);
        Labels labels = Labels.from(1, 2);
        when(nodeCursor.labels()).thenReturn(labels);
        when(nodeCursor.labelsAndProperties(any(PropertyCursor.class), any(PropertySelection.class)))
                .thenReturn(labels);
        long node = 1;

        // when
        operations.nodeApplyChanges(
                node, IntSets.immutable.of(3), IntSets.immutable.of(1), IntObjectMaps.immutable.of(1, intValue(10)));

        // then
        verify(locks).acquireExclusive(any(), eq(ResourceType.NODE), eq(1L));
        verify(locks).acquireShared(any(), eq(ResourceType.LABEL), eq(1L));
        verify(locks).acquireShared(any(), eq(ResourceType.LABEL), eq(3L));
        verify(locks)
                .acquireShared(
                        any(), eq(ResourceType.LABEL), eq(SchemaDescriptorImplementation.TOKEN_INDEX_LOCKING_IDS));
        verify(locks).acquireShared(any(), eq(ResourceType.LABEL), eq(1L), eq(2L));
        verify(storageLocks).acquireNodeLabelChangeLock(any(), eq(node), eq(1));
        verify(storageLocks).acquireNodeLabelChangeLock(any(), eq(node), eq(3));
    }

    @Test
    void setOntologyShouldRequireSchemaWritePrivilege() {
        when(transaction.securityContext())
                .thenReturn(SecurityContext.authDisabled(
                        StaticAccessMode.WRITE, ClientConnectionInfo.EMBEDDED_CONNECTION, DB_NAME));

        assertThatThrownBy(() -> operations.setOntology("x")).isInstanceOf(AuthorizationViolationException.class);
        verify(txState, never()).setOntology(any());
    }

    @Test
    void setOntologyShouldFailWhenStorageEngineDoesNotSupportIt() {
        kernelVersion = KernelVersion.VERSION_ONTOLOGY_STORE;

        assertThatThrownBy(() -> operations.setOntology("x")).isInstanceOf(OntologyNotSupportedException.class);
        verify(txState, never()).setOntology(any());
        verify(locks, never()).acquireExclusive(any(), eq(ResourceType.ONTOLOGY), any(long[].class));
    }

    @Test
    void setOntologyShouldFailAfterChunkCommit() {
        kernelVersion = KernelVersion.VERSION_ONTOLOGY_STORE;
        supportsOntology = true;
        when(txState.isMultiChunk()).thenReturn(true);

        assertThatThrownBy(() -> operations.setOntology("x"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("The ontology can not be set in a transaction that has already committed a chunk");
        verify(txState, never()).setOntology(any());
        verify(locks, never()).acquireExclusive(any(), eq(ResourceType.ONTOLOGY), any(long[].class));
    }

    @Test
    void setOntologyShouldLockAndRecordValue() {
        kernelVersion = KernelVersion.VERSION_ONTOLOGY_STORE;
        supportsOntology = true;

        operations.setOntology("x");

        verify(locks).acquireExclusive(any(), eq(ResourceType.ONTOLOGY), eq(0L));
        verify(txState).setOntology("x");
    }

    @Test
    void relationshipApplyChangesShouldLockRelationshipAndType() throws Exception {
        // given
        int type = 5;
        when(relationshipCursor.next()).thenReturn(true);
        when(relationshipCursor.type()).thenReturn(type);
        long relationship = 1;

        // when
        operations.relationshipApplyChanges(relationship, IntObjectMaps.immutable.of(1, intValue(10)));

        // then
        verify(locks).acquireExclusive(any(), eq(ResourceType.RELATIONSHIP), eq(1L));
        verify(locks).acquireShared(any(), eq(ResourceType.RELATIONSHIP_TYPE), eq((long) type));
    }

    @Test
    void creationOfEndpointLabelConstraintShouldLockTypeAndLabels() throws Exception {
        int expectedType = 5;
        int expectedLabelId = 1;

        when(relationshipCursor.next()).thenReturn(false);
        RelationshipEndpointLabelSchemaDescriptor relationshipEndpointLabelSchemaDescriptor =
                SchemaDescriptors.forRelationshipEndpointLabel(expectedType);
        operations.relationshipEndpointLabelConstraintCreate(
                relationshipEndpointLabelSchemaDescriptor, "SomeName", expectedLabelId, EndpointType.START);

        verify(locks).acquireExclusive(any(), eq(ResourceType.RELATIONSHIP_TYPE), eq((long) expectedType));
        verify(locks).acquireExclusive(any(), eq(ResourceType.LABEL), eq((long) expectedLabelId));
    }

    @Test
    void creationOfNodeLabelExistenceConstraintShouldLockLabels() throws Exception {
        int schemaLabelId = 1;
        int requiredLabelId = 2;

        NodeLabelExistenceSchemaDescriptor nodeLabelExistenceSchemaDescriptor =
                SchemaDescriptors.forNodeLabelExistence(schemaLabelId);
        operations.nodeLabelExistenceConstraintCreate(nodeLabelExistenceSchemaDescriptor, "SomeName", requiredLabelId);

        verify(locks).acquireExclusive(any(), eq(ResourceType.LABEL), eq((long) schemaLabelId));
        verify(locks).acquireExclusive(any(), eq(ResourceType.LABEL), eq((long) requiredLabelId));
    }

    @Test
    void shouldFailAssertWhenIncompatibleGraphTypeDependence() throws Exception {
        int labelId = 1;
        int propertyId = 2;
        int otherPropertyId = 3;
        Iterator<ConstraintDescriptor> iterator =
                Iterators.iterator(ConstraintDescriptorFactory.existsForLabel(true, labelId, propertyId));
        LabelSchemaDescriptor schemaDescriptor = SchemaDescriptors.forLabel(labelId, otherPropertyId);
        when(storageReader.constraintsGetForSchema(schemaDescriptor)).thenReturn(Collections.emptyIterator());
        when(storageReader.constraintsGetForLabel(labelId)).thenReturn(iterator);
        when(txState.hasChanges()).thenReturn(false);
        when(storageReader.constraintExists(any())).thenReturn(true);

        when(tokenHolders.labelTokens().getTokenById(anyInt())).thenReturn(new NamedToken("Label", labelId));
        when(tokenHolders.propertyKeyTokens().getTokenById(anyInt()))
                .thenReturn(new NamedToken("Property", propertyId));
        assertThatThrownBy(() -> operations.nodePropertyExistenceConstraintCreate(schemaDescriptor, "name2", false))
                .hasMessageContainingAll("Graph type", "dependent", "independent", "incompatible");
    }

    @Test
    void shouldFailToDropDependentConstraint() {
        int labelId = 1;
        int propertyId = 2;
        ExistenceConstraintDescriptor constraint =
                existsForLabel(true, labelId, propertyId).withName("constraint");

        var e = catchThrowableOfType(
                DropConstraintFailureException.class, () -> operations.constraintDrop(constraint, false));

        assertThat(e.getMessage()).isEqualTo("Unable to drop constraint: Cannot drop dependent constraint");
        assertThat(e.gqlStatus()).isEqualTo("50N12");
        assertThat(e.statusDescription())
                .isEqualTo(
                        "error: general processing exception - constraint drop failed. Unable to drop 'constraint'.");
        assertThat(e.cause()).isPresent();
        var cause = e.cause().get();
        assertThat(cause.gqlStatus()).isEqualTo("22N68");
        assertThat(cause.statusDescription())
                .isEqualTo(
                        "error: data exception - dependent constraint managed individually. Dependent constraints cannot be managed individually and must be managed together with its graph type.");
    }

    protected String runForSecurityLevel(Executable executable, AccessMode mode, boolean shouldBeAuthorized)
            throws Exception {
        SecurityContext securityContext =
                SecurityContext.authDisabled(mode, ClientConnectionInfo.EMBEDDED_CONNECTION, DB_NAME);
        when(transaction.securityContext()).thenReturn(securityContext);
        when(transaction.securityAuthorizationHandler()).thenReturn(new SecurityAuthorizationHandler(securityLog));

        when(nodeCursor.next()).thenReturn(true);
        when(nodeCursor.hasLabel(2)).thenReturn(false);
        when(nodeCursor.hasLabel(3)).thenReturn(true);
        when(tokenHolders.labelTokens().getTokenById(anyInt())).thenReturn(new NamedToken("Label", 2));
        if (shouldBeAuthorized) {
            assertAuthorized(executable);
            return null;
        } else {
            AuthorizationViolationException exception = assertThrows(AuthorizationViolationException.class, executable);
            return exception.getMessage();
        }
    }

    private static void assertAuthorized(Executable executable) {
        try {
            executable.execute();
        } catch (AuthorizationViolationException e) {
            throw new AssertionFailedError(e.getMessage(), e);
        } catch (EntityNotFoundException e) {
            // Don't care about this
        } catch (Throwable t) {
            throw new AssertionFailedError("Unexpected exception thrown: " + t.getMessage(), t);
        }
    }

    private static TokenHolders mockedTokenHolders() {
        return new TokenHolders(mock(TokenHolder.class), mock(TokenHolder.class), mock(TokenHolder.class));
    }

    public static void returnRelationships(KernelTransactionImplementation ktx, final TestRelationshipChain relIds) {
        StubRead read = new StubRead();
        when(ktx.dataRead()).thenReturn(read);
        StubCursorFactory cursorFactory = new StubCursorFactory(true);
        cursorFactory.withRelationshipTraversalCursors(new StubRelationshipCursor(relIds));

        when(ktx.lockTracer()).thenReturn(NONE);
        when(ktx.cursors()).thenReturn(cursorFactory);
        when(ktx.ambientNodeCursor()).thenAnswer(args -> new StubNodeCursor(false).withNode(42L));
    }
}
