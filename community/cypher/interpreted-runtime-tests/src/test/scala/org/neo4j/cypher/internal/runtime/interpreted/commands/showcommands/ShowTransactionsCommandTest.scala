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
package org.neo4j.cypher.internal.runtime.interpreted.commands.showcommands

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.when
import org.neo4j.configuration.Config
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.NoNames
import org.neo4j.cypher.internal.ast.ShowTransactionsClause
import org.neo4j.cypher.internal.logical.plans.CommandDefaultColumn
import org.neo4j.cypher.internal.logical.plans.CommandYieldColumn
import org.neo4j.cypher.internal.runtime.QueryStatistics
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.dbms.database.DatabaseContext
import org.neo4j.dbms.database.DatabaseContextProvider
import org.neo4j.internal.kernel.api.connectioninfo.ClientConnectionInfo
import org.neo4j.internal.kernel.api.security.AdminActionOnResource
import org.neo4j.internal.kernel.api.security.AuthSubject
import org.neo4j.internal.kernel.api.security.PermissionState
import org.neo4j.internal.kernel.api.security.PrivilegeAction.SHOW_TRANSACTION
import org.neo4j.internal.kernel.api.security.UserSegment
import org.neo4j.kernel.api.KernelTransactionHandle
import org.neo4j.kernel.api.TerminationMark
import org.neo4j.kernel.api.exceptions.Status
import org.neo4j.kernel.api.query.ExecutingQuery
import org.neo4j.kernel.api.query.ExtendedQueryStatistics
import org.neo4j.kernel.api.query.QuerySnapshot
import org.neo4j.kernel.database.AbstractDatabase
import org.neo4j.kernel.database.DatabaseIdFactory
import org.neo4j.kernel.database.NamedDatabaseId
import org.neo4j.kernel.impl.api.TransactionExecutionStatistic
import org.neo4j.kernel.impl.api.TransactionRegistry
import org.neo4j.kernel.impl.api.transaction.trace.TransactionInitializationTrace
import org.neo4j.kernel.impl.query.clientconnection.BoltConnectionInfo
import org.neo4j.kernel.internal.GraphDatabaseAPI
import org.neo4j.lock.ActiveLock
import org.neo4j.lock.LockType
import org.neo4j.lock.ResourceType
import org.neo4j.values.AnyValue
import org.neo4j.values.storable.DurationValue
import org.neo4j.values.storable.StringValue
import org.neo4j.values.storable.Values
import org.neo4j.values.virtual.VirtualValues

import java.net.InetSocketAddress
import java.time.Duration
import java.time.OffsetDateTime
import java.util
import java.util.Collections

import scala.jdk.CollectionConverters.MapHasAsJava
import scala.jdk.CollectionConverters.SeqHasAsJava
import scala.jdk.CollectionConverters.SetHasAsJava

class ShowTransactionsCommandTest extends ShowCommandTestBase {

  private val defaultColumns =
    ShowTransactionsClause(
      NoNames,
      None,
      List.empty,
      yieldAll = false,
      None,
      returnCypher5Types = false
    )(InputPosition.NONE)
      .unfilteredColumns
      .columns
      .map(sc => CommandDefaultColumn(sc.name, sc.cypherType))

  private val allColumns =
    ShowTransactionsClause(
      NoNames,
      None,
      List.empty,
      yieldAll = true,
      // This yield/with doesn't impact columns so can set it to None here even if we have the yieldAll=true
      None,
      returnCypher5Types = false
    )(InputPosition.NONE)
      .unfilteredColumns
      .columns
      .map(sc => CommandDefaultColumn(sc.name, sc.cypherType))

  override def beforeEach(): Unit = {
    super.beforeEach()

    // Defaults:
    setupBaseSecurityContext()
    when(ctx.getConfig).thenReturn(Config.defaults())

    val dbCtxProvider = mock[DatabaseContextProvider[DatabaseContext]]
    when(ctx.getDatabaseContextProvider).thenReturn(dbCtxProvider)

    val databaseMap: util.NavigableMap[NamedDatabaseId, DatabaseContext] = new util.TreeMap()
    val userDbNamedId = DatabaseIdFactory.from(userDbName, util.UUID.randomUUID())
    setupDatabase(userDbName, userDbNamedId, userTxRegistry, databaseMap, started = true)
    setupDatabase(systemDbName, NamedDatabaseId.NAMED_SYSTEM_DATABASE_ID, systemTxRegistry, databaseMap, started = true)
    when(dbCtxProvider.registeredDatabases).thenReturn(databaseMap)
  }

  private def setupDatabase(
    dbName: String,
    dbNamedId: NamedDatabaseId,
    txRegistry: TransactionRegistry,
    databaseMap: util.NavigableMap[NamedDatabaseId, DatabaseContext],
    started: Boolean
  ): Unit = {
    val dbContext = mock[DatabaseContext]
    setupDbDependencies(dbContext, txRegistry)
    databaseMap.put(dbNamedId, dbContext)

    val db = mock[AbstractDatabase]
    when(dbContext.database()).thenReturn(db)
    when(db.isStarted).thenReturn(started)
    when(db.getNamedDatabaseId).thenReturn(dbNamedId)

    val dbFacade = mock[GraphDatabaseAPI]
    when(dbContext.databaseFacade()).thenReturn(dbFacade)
    when(dbFacade.databaseName()).thenReturn(dbName)
  }

  private def setupTxHandles() = {
    val userAuthSubject = mock[AuthSubject]
    when(userAuthSubject.executingUser()).thenReturn(username)

    // Transaction 1

    val txHandle1 = mock[KernelTransactionHandle]
    when(txHandle1.subject()).thenReturn(userAuthSubject)
    when(txHandle1.getTransactionSequenceNumber).thenReturn(0L)
    when(txHandle1.getUserTransactionName).thenReturn(tx1)
    when(txHandle1.isClosing).thenReturn(false)
    when(txHandle1.transactionStatistic()).thenReturn(TransactionExecutionStatistic.NOT_AVAILABLE)
    when(txHandle1.clientInfo()).thenReturn(util.Optional.of(ClientConnectionInfo.EMBEDDED_CONNECTION))
    when(txHandle1.startTime()).thenReturn(500L)
    when(txHandle1.getMetaData).thenReturn(util.Collections.emptyMap())
    when(txHandle1.getStatusDetails).thenReturn("")
    when(txHandle1.activeLocks(org.neo4j.memory.EmptyMemoryTracker.INSTANCE)).thenAnswer(_ =>
      util.Collections.emptyList()
    )
    when(txHandle1.activeLockCount()).thenReturn(0L)
    when(txHandle1.transactionInitialisationTrace()).thenReturn(new TransactionInitializationTrace())
    when(txHandle1.terminationMark).thenReturn(
      util.Optional.of(new TerminationMark(Status.Transaction.TransactionTimedOut, 600L))
    )
    when(txHandle1.executingQuery()).thenReturn(util.Optional.empty())

    // Transaction 2

    val txHandle2 = mock[KernelTransactionHandle]
    when(txHandle2.subject()).thenReturn(AuthSubject.AUTH_DISABLED)
    when(txHandle2.getTransactionSequenceNumber).thenReturn(1L)
    when(txHandle2.getUserTransactionName).thenReturn(tx2)
    when(txHandle2.isClosing).thenReturn(false)
    val txStatistics2 = mock[TransactionExecutionStatistic]
    when(txHandle2.transactionStatistic()).thenReturn(txStatistics2)
    when(txStatistics2.getElapsedTimeMillis).thenReturn(1000L)
    when(txStatistics2.getCpuTimeMillis).thenReturn(90L)
    when(txStatistics2.getWaitTimeMillis).thenReturn(3L)
    when(txStatistics2.getIdleTimeMillis).thenReturn(6L)
    when(txStatistics2.getNativeAllocatedBytes).thenReturn(55L)
    when(txStatistics2.getEstimatedUsedHeapMemory).thenReturn(10L)
    when(txStatistics2.getPageHits).thenReturn(7L)
    when(txStatistics2.getPageFaults).thenReturn(2L)

    when(txHandle2.clientInfo()).thenReturn(util.Optional.empty())
    when(txHandle2.startTime()).thenReturn(1500L)
    when(txHandle2.getMetaData).thenReturn(util.Collections.emptyMap())
    when(txHandle2.getStatusDetails).thenReturn("")
    when(txHandle2.activeLocks(org.neo4j.memory.EmptyMemoryTracker.INSTANCE)).thenAnswer(_ =>
      List[ActiveLock](new ActiveLock(ResourceType.LABEL, LockType.SHARED, 1L, 0L)).asJava
    )
    when(txHandle2.activeLockCount()).thenReturn(1L)
    when(txHandle2.transactionInitialisationTrace()).thenReturn(TransactionInitializationTrace.NONE)
    when(txHandle2.terminationMark).thenReturn(util.Optional.empty())

    val query2 = mock[ExecutingQuery]
    when(txHandle2.executingQuery()).thenReturn(util.Optional.of(query2))
    val querySnapshot2 = mock[QuerySnapshot]
    val queryStatistics2 = mock[QueryStatistics]
    when(query2.snapshot()).thenReturn(querySnapshot2)
    when(querySnapshot2.internalQueryId).thenReturn(2L)
    when(querySnapshot2.obfuscatedQueryText).thenReturn(
      util.Optional.of("MATCH (n:IndexedLabel {indexedProperty:3}) RETURN n")
    )
    when(querySnapshot2.resourceInformation()).thenReturn(util.Collections.emptyMap())
    when(querySnapshot2.transactionSequenceNumber()).thenReturn(2L)
    when(querySnapshot2.parentTransactionSequenceNumber()).thenReturn(-1L)
    when(querySnapshot2.obfuscatedQueryParameters()).thenReturn(util.Optional.empty())
    when(querySnapshot2.planner()).thenReturn("COST")
    when(querySnapshot2.runtime()).thenReturn("PIPELINED")
    when(querySnapshot2.indexes()).thenReturn(List(Map(
      "identifier" -> "n",
      "label" -> "IndexedLabel",
      "indexType" -> "SCHEMA INDEX",
      "propertyKey" -> "indexedProperty",
      "entityType" -> "NODE",
      "labelId" -> "0"
    ).asJava).asJava)
    when(querySnapshot2.startTimestampMillis()).thenReturn(1502L)
    when(querySnapshot2.status()).thenReturn("running")
    when(querySnapshot2.activeLockCount()).thenReturn(1L)
    when(querySnapshot2.waitingLocks()).thenReturn(List[ActiveLock](
      new ActiveLock(ResourceType.INDEX_ENTRY, LockType.EXCLUSIVE, 0L, 1L)
    ).asJava)
    when(querySnapshot2.elapsedTimeMicros()).thenReturn(90L)
    when(querySnapshot2.cpuTimeMicros()).thenReturn(util.OptionalLong.of(83L))
    when(querySnapshot2.waitTimeMicros()).thenReturn(2L)
    when(querySnapshot2.idleTimeMicros()).thenReturn(util.OptionalLong.of(5L))
    when(querySnapshot2.allocatedBytes()).thenReturn(50L)
    when(querySnapshot2.pageHits()).thenReturn(5L)
    when(querySnapshot2.pageFaults()).thenReturn(1L)
    when(querySnapshot2.queryStatistics()).thenReturn(queryStatistics2)

    // Transaction 3

    val txHandle3 = mock[KernelTransactionHandle]
    when(txHandle3.subject()).thenReturn(userAuthSubject)
    when(txHandle3.getTransactionSequenceNumber).thenReturn(0L)
    when(txHandle3.getUserTransactionName).thenReturn(tx3)
    when(txHandle3.isClosing).thenReturn(false)
    val txStatistics3 = mock[TransactionExecutionStatistic]
    when(txHandle3.transactionStatistic()).thenReturn(txStatistics3)
    when(txStatistics3.getElapsedTimeMillis).thenReturn(300L)
    when(txStatistics3.getCpuTimeMillis).thenReturn(0L)
    when(txStatistics3.getWaitTimeMillis).thenReturn(0L)
    when(txStatistics3.getIdleTimeMillis).thenReturn(0L)
    when(txStatistics3.getNativeAllocatedBytes).thenReturn(0L)
    when(txStatistics3.getEstimatedUsedHeapMemory).thenReturn(0L)
    when(txStatistics3.getPageHits).thenReturn(0L)
    when(txStatistics3.getPageFaults).thenReturn(0L)

    when(txHandle3.clientInfo()).thenReturn(util.Optional.of(new BoltConnectionInfo(
      "testConnection",
      "test",
      new InetSocketAddress("127.0.0.1", 56789),
      new InetSocketAddress("127.0.0.1", 7687),
      Collections.emptyMap()
    )))
    when(txHandle3.startTime()).thenReturn(42L)
    when(txHandle3.getMetaData).thenReturn(Map[String, AnyRef]("key" -> "value").asJava)
    when(txHandle3.getStatusDetails).thenReturn("I'm a status detail string")
    when(txHandle3.activeLocks(org.neo4j.memory.EmptyMemoryTracker.INSTANCE)).thenAnswer(_ =>
      List[ActiveLock](
        new ActiveLock(ResourceType.INDEX_ENTRY, LockType.EXCLUSIVE, 0L, 1L),
        new ActiveLock(ResourceType.NODE, LockType.SHARED, 0L, 2L)
      ).asJava
    )
    when(txHandle3.activeLockCount()).thenReturn(2L)
    when(txHandle3.transactionInitialisationTrace()).thenReturn(TransactionInitializationTrace.NONE)
    when(txHandle3.terminationMark).thenReturn(util.Optional.empty())

    val query3 = mock[ExecutingQuery]
    when(txHandle3.executingQuery()).thenReturn(util.Optional.of(query3))
    val querySnapshot3 = mock[QuerySnapshot]
    val queryStatistics3 = mock[QueryStatistics]
    when(query3.snapshot()).thenReturn(querySnapshot3)
    when(querySnapshot3.internalQueryId).thenReturn(3L)
    when(querySnapshot3.obfuscatedQueryText).thenReturn(util.Optional.of("CREATE ROLE $name"))
    when(querySnapshot3.resourceInformation()).thenReturn(Map[String, AnyRef]("key" -> "value").asJava)
    when(querySnapshot3.transactionSequenceNumber()).thenReturn(0L)
    when(querySnapshot3.obfuscatedQueryParameters()).thenReturn(
      util.Optional.of(VirtualValues.map(Array("name"), Array(Values.stringValue("Foo"))))
    )
    when(querySnapshot3.planner()).thenReturn("ADMINISTRATION")
    when(querySnapshot3.runtime()).thenReturn("SYSTEM")
    when(querySnapshot3.indexes()).thenReturn(util.Collections.emptyList())
    when(querySnapshot3.startTimestampMillis()).thenReturn(42L)
    when(querySnapshot3.status()).thenReturn("running")
    when(querySnapshot3.activeLockCount()).thenReturn(2L)
    when(querySnapshot3.elapsedTimeMicros()).thenReturn(2000L)
    when(querySnapshot3.cpuTimeMicros()).thenReturn(util.OptionalLong.empty())
    when(querySnapshot3.waitTimeMicros()).thenReturn(0L)
    when(querySnapshot3.idleTimeMicros()).thenReturn(util.OptionalLong.empty())
    when(querySnapshot3.allocatedBytes()).thenReturn(0L)
    when(querySnapshot3.pageHits()).thenReturn(0L)
    when(querySnapshot3.pageFaults()).thenReturn(0L)
    when(querySnapshot3.queryStatistics()).thenReturn(queryStatistics3)

    (txHandle1, txHandle2, txHandle3)
  }

  // Only checks the given parameters
  private def checkResult(
    resultMap: Map[String, AnyValue],
    txId: Option[String],
    database: Option[String] = None,
    queryId: Option[String] = None,
    connectionId: Option[String] = None,
    clientAddress: Option[String] = None,
    username: Option[String] = None,
    currentQuery: Option[String] = None,
    startTime: Option[AnyValue] = None,
    status: Option[String] = None,
    elapsedTime: Option[AnyValue] = None,
    outerTxId: Option[String] = None,
    metaData: Option[AnyValue] = None,
    params: Option[AnyValue] = None,
    planner: Option[String] = None,
    runtime: Option[String] = None,
    indexes: Option[List[AnyValue]] = None,
    queryStartTime: Option[AnyValue] = None,
    protocol: Option[String] = None,
    requestUri: Option[String] = None,
    queryStatus: Option[String] = None,
    statusDetails: Option[String] = None,
    resourceInfo: Option[AnyValue] = None,
    activeLockCount: Option[Long] = None,
    queryActiveLockCount: Option[AnyValue] = None,
    cpuTime: Option[AnyValue] = None,
    waitTime: Option[AnyValue] = None,
    idleTime: Option[AnyValue] = None,
    queryElapsedTime: Option[AnyValue] = None,
    queryCpuTime: Option[AnyValue] = None,
    queryWaitTime: Option[AnyValue] = None,
    queryIdleTime: Option[AnyValue] = None,
    queryAllocatedBytes: Option[AnyValue] = None,
    allocatedDirectBytes: Option[AnyValue] = None,
    estimatedUsedHeapMemory: Option[AnyValue] = None,
    pageHits: Option[Long] = None,
    pageFaults: Option[Long] = None,
    queryPageHits: Option[AnyValue] = None,
    queryPageFaults: Option[AnyValue] = None,
    startOfInitStackTrace: Option[String] = None
  ): Unit = {
    withClue("transactionId:") {
      txId.foreach(expected =>
        resultMap(ShowTransactionsClause.transactionIdColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("database:") {
      database.foreach(expected =>
        resultMap(ShowTransactionsClause.databaseColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("currentQueryId:") {
      queryId.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryIdColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("connectionId:") {
      connectionId.foreach(expected =>
        resultMap(ShowTransactionsClause.connectionIdColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("clientAddress:") {
      clientAddress.foreach(expected =>
        resultMap(ShowTransactionsClause.clientAddressColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("username:") {
      username.foreach(expected =>
        resultMap(ShowTransactionsClause.usernameColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("currentQuery:") {
      currentQuery.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("startTime:") {
      startTime.foreach(expected =>
        resultMap(ShowTransactionsClause.startTimeColumn) should be(expected)
      )
    }
    withClue("status:") {
      status.foreach(expected => resultMap(ShowTransactionsClause.statusColumn) should be(Values.stringValue(expected)))
    }
    withClue("elapsedTime:") {
      elapsedTime.foreach(expected => resultMap(ShowTransactionsClause.elapsedTimeColumn) should be(expected))
    }
    withClue("outerTransactionId:") {
      outerTxId.foreach(expected =>
        resultMap(ShowTransactionsClause.outerTransactionIdColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("metaData:") {
      metaData.foreach(expected => resultMap(ShowTransactionsClause.metaDataColumn) should be(expected))
    }
    withClue("parameters:") {
      params.foreach(expected => resultMap(ShowTransactionsClause.parametersColumn) should be(expected))
    }
    withClue("planner:") {
      planner.foreach(expected =>
        resultMap(ShowTransactionsClause.plannerColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("runtime:") {
      runtime.foreach(expected =>
        resultMap(ShowTransactionsClause.runtimeColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("indexes:") {
      indexes.foreach(maybeExpected => {
        val expected = if (maybeExpected == null) Values.NO_VALUE else VirtualValues.list(maybeExpected: _*)
        resultMap(ShowTransactionsClause.indexesColumn) should be(expected)
      })
    }
    withClue("currentQueryStartTime:") {
      queryStartTime.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryStartTimeColumn) should be(expected)
      )
    }
    withClue("protocol:") {
      protocol.foreach(expected =>
        resultMap(ShowTransactionsClause.protocolColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("requestUri:") {
      requestUri.foreach(expected =>
        if (expected == null) resultMap(ShowTransactionsClause.requestUriColumn) should be(Values.NO_VALUE)
        else resultMap(ShowTransactionsClause.requestUriColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("currentQueryStatus:") {
      queryStatus.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryStatusColumn) should be(Values.stringOrNoValue(expected))
      )
    }
    withClue("statusDetails:") {
      statusDetails.foreach(expected =>
        resultMap(ShowTransactionsClause.statusDetailsColumn) should be(Values.stringValue(expected))
      )
    }
    withClue("resourceInformation:") {
      resourceInfo.foreach(expected => resultMap(ShowTransactionsClause.resourceInformationColumn) should be(expected))
    }
    withClue("activeLockCount:") {
      activeLockCount.foreach(expected =>
        resultMap(ShowTransactionsClause.activeLockCountColumn) should be(Values.longValue(expected))
      )
    }
    withClue("currentQueryActiveLockCount:") {
      queryActiveLockCount.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryActiveLockCountColumn) should be(expected)
      )
    }
    withClue("cpuTime:") {
      cpuTime.foreach(expected => resultMap(ShowTransactionsClause.cpuTimeColumn) should be(expected))
    }
    withClue("waitTime:") {
      waitTime.foreach(expected => resultMap(ShowTransactionsClause.waitTimeColumn) should be(expected))
    }
    withClue("idleTime:") {
      idleTime.foreach(expected => resultMap(ShowTransactionsClause.idleTimeColumn) should be(expected))
    }
    withClue("currentQueryElapsedTime:") {
      queryElapsedTime.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryElapsedTimeColumn) should be(expected)
      )
    }
    withClue("currentQueryCpuTime:") {
      queryCpuTime.foreach(expected => resultMap(ShowTransactionsClause.currentQueryCpuTimeColumn) should be(expected))
    }
    withClue("currentQueryWaitTime:") {
      queryWaitTime.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryWaitTimeColumn) should be(expected)
      )
    }
    withClue("currentQueryIdleTime:") {
      queryIdleTime.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryIdleTimeColumn) should be(expected)
      )
    }
    withClue("currentQueryAllocatedBytes:") {
      queryAllocatedBytes.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryAllocatedBytesColumn) should be(expected)
      )
    }
    withClue("allocatedDirectBytes:") {
      allocatedDirectBytes.foreach(expected =>
        resultMap(ShowTransactionsClause.allocatedDirectBytesColumn) should be(expected)
      )
    }
    withClue("estimatedUsedHeapMemory:") {
      estimatedUsedHeapMemory.foreach(expected =>
        resultMap(ShowTransactionsClause.estimatedUsedHeapMemoryColumn) should be(expected)
      )
    }
    withClue("pageHits:") {
      pageHits.foreach(expected =>
        resultMap(ShowTransactionsClause.pageHitsColumn) should be(Values.longValue(expected))
      )
    }
    withClue("pageFaults:") {
      pageFaults.foreach(expected =>
        resultMap(ShowTransactionsClause.pageFaultsColumn) should be(Values.longValue(expected))
      )
    }
    withClue("currentQueryPageHits:") {
      queryPageHits.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryPageHitsColumn) should be(expected)
      )
    }
    withClue("currentQueryPageFaults:") {
      queryPageFaults.foreach(expected =>
        resultMap(ShowTransactionsClause.currentQueryPageFaultsColumn) should be(expected)
      )
    }
    withClue("initializationStackTrace:") {
      startOfInitStackTrace.foreach(expected => {
        if (expected.isEmpty) {
          // If Some("") -> check it is the empty string
          resultMap(ShowTransactionsClause.initializationStackTraceColumn) should be(Values.stringValue(""))
        } else {
          // If Some("string value") -> check that stacktrace starts with given value
          // this to avoid it breaking due to line number changes in stacktrace
          resultMap(ShowTransactionsClause.initializationStackTraceColumn)
            .asInstanceOf[StringValue].stringValue() should startWith(expected.get)
        }
      })
    }
  }

  // Tests

  test("show transactions should give back correct default values") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 3
    val sortedResult = result.sortBy(m => m("transactionId").asInstanceOf[StringValue].stringValue())
    checkResult(
      sortedResult.head,
      txId = tx1,
      database = userDbName,
      queryId = Some(null),
      connectionId = "",
      clientAddress = Some(null),
      username = username,
      currentQuery = Some(null),
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:00.5Z")),
      status = "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]",
      elapsedTime = Values.durationValue(Duration.ofMillis(-1L))
    )
    checkResult(
      sortedResult(1),
      txId = tx2,
      database = userDbName,
      queryId = "query-2",
      connectionId = "",
      clientAddress = Some(null),
      username = AuthSubject.AUTH_DISABLED.executingUser(),
      currentQuery = "MATCH (n:IndexedLabel {indexedProperty:3}) RETURN n",
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:01.5Z")),
      status = s"Blocked by: [$tx3]",
      elapsedTime = Values.durationValue(Duration.ofMillis(1000L))
    )
    checkResult(
      sortedResult(2),
      txId = tx3,
      database = systemDbName,
      queryId = "query-3",
      connectionId = "testConnection",
      clientAddress = "127.0.0.1:56789",
      username = username,
      currentQuery = "CREATE ROLE $name",
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:00.042Z")),
      status = "Running",
      elapsedTime = Values.durationValue(Duration.ofMillis(300L))
    )
    // confirm no verbose columns:
    result.foreach(res => {
      res.keys.toList should contain noElementsOf List(
        ShowTransactionsClause.outerTransactionIdColumn,
        ShowTransactionsClause.metaDataColumn,
        ShowTransactionsClause.parametersColumn,
        ShowTransactionsClause.plannerColumn,
        ShowTransactionsClause.runtimeColumn,
        ShowTransactionsClause.indexesColumn,
        ShowTransactionsClause.currentQueryStartTimeColumn,
        ShowTransactionsClause.protocolColumn,
        ShowTransactionsClause.requestUriColumn,
        ShowTransactionsClause.currentQueryStatusColumn,
        ShowTransactionsClause.statusDetailsColumn,
        ShowTransactionsClause.resourceInformationColumn,
        ShowTransactionsClause.activeLockCountColumn,
        ShowTransactionsClause.currentQueryActiveLockCountColumn,
        ShowTransactionsClause.cpuTimeColumn,
        ShowTransactionsClause.waitTimeColumn,
        ShowTransactionsClause.idleTimeColumn,
        ShowTransactionsClause.currentQueryElapsedTimeColumn,
        ShowTransactionsClause.currentQueryCpuTimeColumn,
        ShowTransactionsClause.currentQueryWaitTimeColumn,
        ShowTransactionsClause.currentQueryIdleTimeColumn,
        ShowTransactionsClause.currentQueryAllocatedBytesColumn,
        ShowTransactionsClause.allocatedDirectBytesColumn,
        ShowTransactionsClause.estimatedUsedHeapMemoryColumn,
        ShowTransactionsClause.pageHitsColumn,
        ShowTransactionsClause.pageFaultsColumn,
        ShowTransactionsClause.currentQueryPageHitsColumn,
        ShowTransactionsClause.currentQueryPageFaultsColumn,
        ShowTransactionsClause.initializationStackTraceColumn
      )
    })
  }

  test("show transactions should give back correct full values") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When
    val showTx = ShowTransactionsCommand(None, allColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 3
    val sortedResult = result.sortBy(m => m("transactionId").asInstanceOf[StringValue].stringValue())
    checkResult(
      sortedResult.head,
      txId = tx1,
      database = userDbName,
      queryId = Some(null),
      connectionId = "",
      clientAddress = Some(null),
      username = username,
      currentQuery = Some(null),
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:00.5Z")),
      status = "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]",
      elapsedTime = Values.durationValue(Duration.ofMillis(-1L)),
      outerTxId = Some(null),
      metaData = VirtualValues.EMPTY_MAP,
      params = Values.NO_VALUE,
      planner = Some(null),
      runtime = Some(null),
      indexes = Some(null),
      queryStartTime = Values.NO_VALUE,
      protocol = "embedded",
      requestUri = Some(null),
      queryStatus = Some(null),
      statusDetails = "",
      resourceInfo = VirtualValues.EMPTY_MAP,
      activeLockCount = 0L,
      queryActiveLockCount = Values.NO_VALUE,
      cpuTime = Values.NO_VALUE,
      waitTime = Values.durationValue(Duration.ofMillis(-1L)),
      idleTime = Values.NO_VALUE,
      queryElapsedTime = Values.NO_VALUE,
      queryCpuTime = Values.NO_VALUE,
      queryWaitTime = Values.NO_VALUE,
      queryIdleTime = Values.NO_VALUE,
      queryAllocatedBytes = Values.NO_VALUE,
      allocatedDirectBytes = Values.NO_VALUE,
      estimatedUsedHeapMemory = Values.NO_VALUE,
      pageHits = 0L,
      pageFaults = 0L,
      queryPageHits = Values.NO_VALUE,
      queryPageFaults = Values.NO_VALUE,
      startOfInitStackTrace = "java.lang.Throwable: Transaction initialization stacktrace."
    )
    checkResult(
      sortedResult(1),
      txId = tx2,
      database = userDbName,
      queryId = "query-2",
      connectionId = "",
      clientAddress = Some(null),
      username = AuthSubject.AUTH_DISABLED.executingUser(),
      currentQuery = "MATCH (n:IndexedLabel {indexedProperty:3}) RETURN n",
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:01.5Z")),
      status = s"Blocked by: [$tx3]",
      elapsedTime = Values.durationValue(Duration.ofMillis(1000L)),
      outerTxId = s"$userDbName-transaction-2",
      metaData = VirtualValues.EMPTY_MAP,
      params = VirtualValues.EMPTY_MAP,
      planner = "COST",
      runtime = "PIPELINED",
      indexes = List[AnyValue](VirtualValues.map(
        Array("indexType", "entityType", "identifier", "labelId", "label", "propertyKey"),
        Array(
          Values.stringValue("SCHEMA INDEX"),
          Values.stringValue("NODE"),
          Values.stringValue("n"),
          Values.stringValue("0"),
          Values.stringValue("IndexedLabel"),
          Values.stringValue("indexedProperty")
        )
      )),
      queryStartTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:01.502Z")),
      protocol = "",
      requestUri = Some(null),
      queryStatus = "running",
      statusDetails = "",
      resourceInfo = VirtualValues.EMPTY_MAP,
      activeLockCount = 1L,
      queryActiveLockCount = Values.longValue(1L),
      cpuTime = Values.durationValue(Duration.ofMillis(90L)),
      waitTime = Values.durationValue(Duration.ofMillis(3L)),
      idleTime = Values.durationValue(Duration.ofMillis(6L)),
      queryElapsedTime = DurationValue.ZERO,
      queryCpuTime = DurationValue.ZERO,
      queryWaitTime = DurationValue.ZERO,
      queryIdleTime = DurationValue.ZERO,
      queryAllocatedBytes = Values.longValue(50L),
      allocatedDirectBytes = Values.longValue(55L),
      estimatedUsedHeapMemory = Values.longValue(10L),
      pageHits = 7L,
      pageFaults = 2L,
      queryPageHits = Values.longValue(5L),
      queryPageFaults = Values.longValue(1L),
      startOfInitStackTrace = ""
    )
    checkResult(
      sortedResult(2),
      txId = tx3,
      database = systemDbName,
      queryId = "query-3",
      connectionId = "testConnection",
      clientAddress = "127.0.0.1:56789",
      username = username,
      currentQuery = "CREATE ROLE $name",
      startTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:00.042Z")),
      status = "Running",
      elapsedTime = Values.durationValue(Duration.ofMillis(300L)),
      outerTxId = "",
      metaData = VirtualValues.map(Array("key"), Array(Values.stringValue("value"))),
      params = VirtualValues.map(Array("name"), Array(Values.stringValue("Foo"))),
      planner = "ADMINISTRATION",
      runtime = "SYSTEM",
      indexes = List.empty[AnyValue],
      queryStartTime = Values.temporalValue(OffsetDateTime.parse("1970-01-01T00:00:00.042Z")),
      protocol = "bolt",
      requestUri = "127.0.0.1:7687",
      queryStatus = "running",
      statusDetails = "I'm a status detail string",
      resourceInfo = VirtualValues.map(Array("key"), Array(Values.stringValue("value"))),
      activeLockCount = 2L,
      queryActiveLockCount = Values.longValue(2L),
      cpuTime = DurationValue.ZERO,
      waitTime = DurationValue.ZERO,
      idleTime = DurationValue.ZERO,
      queryElapsedTime = Values.durationValue(Duration.ofMillis(2L)),
      queryCpuTime = Values.NO_VALUE,
      queryWaitTime = DurationValue.ZERO,
      queryIdleTime = DurationValue.ZERO,
      queryAllocatedBytes = Values.longValue(0L),
      allocatedDirectBytes = Values.longValue(0L),
      estimatedUsedHeapMemory = Values.longValue(0L),
      pageHits = 0L,
      pageFaults = 0L,
      queryPageHits = Values.longValue(0L),
      queryPageFaults = Values.longValue(0L),
      startOfInitStackTrace = ""
    )
  }

  test("show transactions should only return given transactions") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When
    val showTx = ShowTransactionsCommand(Some(stringList(tx1)), defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    checkResult(
      result.head,
      txId = tx1
    )
  }

  test("show transactions should not return the transactions sorted (but grouped by database) - show all") {
    // Set-up which transactions is executing (not ordered on txId):
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle2, txHandle1).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When: given transactions not ordered by id
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then: will collect the transactions by database
    // for this test sorted on database id, but that's not guaranteed code-wise
    // as we just get values from a map and doesn't sort them
    result should have size 3
    val txIds = result.map(m => m("transactionId").asInstanceOf[StringValue].stringValue())
    txIds should (be(List(tx3, tx2, tx1)) or be(List(tx3, tx1, tx2)))
  }

  test("show transactions should not return the transactions sorted (but grouped by database) - show listed") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When: given transactions not ordered by id
    val showTx =
      ShowTransactionsCommand(Some(stringList(tx2, tx3, tx1)), defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then: will collect the transactions by database
    // for this test sorted on database id, but that's not guaranteed code-wise
    // as we just get values from a map and doesn't sort them
    result should have size 3
    val txIds = result.map(m => m("transactionId").asInstanceOf[StringValue].stringValue())
    txIds should (be(List(tx3, tx2, tx1)) or be(List(tx3, tx1, tx2)))
  }

  test("show transactions should return nothing for non-existing transaction") {
    // Set-up no executing transactions:
    when(userTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // When
    val showTx = ShowTransactionsCommand(
      Some(stringList("unknown-transaction-1")),
      defaultColumns,
      List.empty,
      CypherVersion.Cypher25
    )()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 0
  }

  test("show transactions should give back correct result for already closed transaction") {
    // Set-up which transactions are executing:
    val (txHandle1, _, _) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // Given
    when(txHandle1.isClosing).thenReturn(true)

    // When
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    checkResult(
      result.head,
      txId = tx1,
      status = "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]"
    )
  }

  test("show transactions should return nothing for stopped databases") {
    // Set-up which transactions are executing
    // (on the stopped database just to show they will not be returned):
    val (txHandle1, txHandle2, _) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)

    // Given: stopped database
    val dbCtxProvider = mock[DatabaseContextProvider[DatabaseContext]]
    when(ctx.getDatabaseContextProvider).thenReturn(dbCtxProvider)

    val databaseMap: util.NavigableMap[NamedDatabaseId, DatabaseContext] = new util.TreeMap()
    val userDbNamedId = DatabaseIdFactory.from(userDbName, util.UUID.randomUUID())
    setupDatabase(userDbName, userDbNamedId, userTxRegistry, databaseMap, started = false)
    when(dbCtxProvider.registeredDatabases).thenReturn(databaseMap)

    // When
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 0
  }

  test("show transactions should only show allowed transactions") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // Given
    when(securityContext.allowsAdminAction(any())).thenAnswer(_.getArgument[AdminActionOnResource](0) match {
      case a: AdminActionOnResource
        if a.matches(new AdminActionOnResource(
          SHOW_TRANSACTION,
          new AdminActionOnResource.DatabaseScope(userDbName),
          new UserSegment(username)
        )) =>
        PermissionState.NOT_GRANTED
      case a: AdminActionOnResource
        if a.matches(new AdminActionOnResource(
          SHOW_TRANSACTION,
          new AdminActionOnResource.DatabaseScope(systemDbName),
          new UserSegment(username)
        )) =>
        PermissionState.EXPLICIT_DENY
      case _ => PermissionState.EXPLICIT_GRANT
    })

    // When
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    checkResult(
      result.head,
      txId = tx2
    )
  }

  test("show transactions should always show users own transactions") {
    // Set-up which transactions is executing:
    val (txHandle1, _, _) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // Given
    val userAuthSubject = mock[AuthSubject]
    when(userAuthSubject.hasUsername(username)).thenReturn(true)
    when(securityContext.subject()).thenReturn(userAuthSubject)

    when(securityContext.allowsAdminAction(any())).thenReturn(PermissionState.EXPLICIT_DENY)

    // When
    val showTx = ShowTransactionsCommand(None, defaultColumns, List.empty, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    checkResult(
      result.head,
      txId = tx1
    )
  }

  test("show transactions should rename columns renamed in YIELD") {
    // Set-up which transactions are executing:
    val (txHandle1, _, _) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // Given: YIELD transactionId AS txId, username AS user, currentQuery, status
    val yieldColumns: List[CommandYieldColumn] = List(
      CommandYieldColumn(
        ShowTransactionsClause.transactionIdColumn,
        "txId"
      ),
      CommandYieldColumn(
        ShowTransactionsClause.usernameColumn,
        "user"
      ),
      CommandYieldColumn(
        ShowTransactionsClause.currentQueryColumn,
        ShowTransactionsClause.currentQueryColumn
      ),
      CommandYieldColumn(
        ShowTransactionsClause.statusColumn,
        ShowTransactionsClause.statusColumn
      )
    )

    // When
    val showTx = ShowTransactionsCommand(None, allColumns, yieldColumns, CypherVersion.Cypher25)()
    val resultOriginal = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    resultOriginal should have size 1
    resultOriginal should be(List(Map(
      ShowTransactionsClause.transactionIdColumn -> Values.stringValue(tx1),
      ShowTransactionsClause.usernameColumn -> Values.stringValue(username),
      ShowTransactionsClause.currentQueryColumn -> Values.NO_VALUE,
      ShowTransactionsClause.statusColumn -> Values.stringValue(
        "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]"
      )
    )))

    // When
    val resultFinal = showTx.rows(queryState, initialCypherRow).toList

    // Then
    resultFinal should have size 1
    resultFinal should be(List(Map(
      "txId" -> Values.stringValue(tx1),
      "user" -> Values.stringValue(username),
      ShowTransactionsClause.currentQueryColumn -> Values.NO_VALUE,
      ShowTransactionsClause.statusColumn -> Values.stringValue(
        "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]"
      )
    )))
  }

  test("show transactions should return progress for transactions with query statistics") {
    // Given: a transaction whose executing query has query statistics
    val userAuthSubject = mock[AuthSubject]
    when(userAuthSubject.executingUser()).thenReturn(username)

    val txHandle = mock[KernelTransactionHandle]
    when(txHandle.subject()).thenReturn(userAuthSubject)
    when(txHandle.getTransactionSequenceNumber).thenReturn(1L)

    val query = mock[ExecutingQuery]
    when(txHandle.executingQuery()).thenReturn(util.Optional.of(query))
    val querySnapshot = mock[QuerySnapshot]
    when(query.snapshot()).thenReturn(querySnapshot)
    when(querySnapshot.parentTransactionSequenceNumber()).thenReturn(-1L)
    when(querySnapshot.transactionSequenceNumber()).thenReturn(1L)

    val queryStatistics = mock[ExtendedQueryStatistics]
    when(queryStatistics.nodesCreated()).thenReturn(1L)
    when(queryStatistics.nodesDeleted()).thenReturn(2L)
    when(queryStatistics.relationshipsCreated()).thenReturn(3L)
    when(queryStatistics.relationshipsDeleted()).thenReturn(4L)
    when(queryStatistics.propertiesSet()).thenReturn(5L)
    when(queryStatistics.labelsAdded()).thenReturn(6L)
    when(queryStatistics.labelsRemoved()).thenReturn(7L)
    when(queryStatistics.getFileLinesRead()).thenReturn(8L)
    when(queryStatistics.getTransactionsStarted()).thenReturn(9L)
    when(queryStatistics.getTransactionsCommitted()).thenReturn(10L)
    when(queryStatistics.getTransactionsRolledBack()).thenReturn(11L)
    when(querySnapshot.queryStatistics()).thenReturn(queryStatistics)

    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // When
    val yieldColumns = List(
      CommandYieldColumn(
        ShowTransactionsClause.currentQueryProgressColumn,
        ShowTransactionsClause.currentQueryProgressColumn
      )
    )
    val showTx = ShowTransactionsCommand(None, defaultColumns, yieldColumns, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    result.head(ShowTransactionsClause.currentQueryProgressColumn) should be(VirtualValues.map(
      Array(
        "nodesCreated",
        "nodesDeleted",
        "relationshipsCreated",
        "relationshipsDeleted",
        "propertiesSet",
        "labelsAdded",
        "labelsRemoved",
        "fileLinesRead",
        "transactionsStarted",
        "transactionsCommitted",
        "transactionsRolledBack"
      ),
      Array(
        Values.longValue(1L),
        Values.longValue(2L),
        Values.longValue(3L),
        Values.longValue(4L),
        Values.longValue(5L),
        Values.longValue(6L),
        Values.longValue(7L),
        Values.longValue(8L),
        Values.longValue(9L),
        Values.longValue(10L),
        Values.longValue(11L)
      )
    ))
  }

  test("show transactions should return null progress for transactions without query statistics") {
    // Given: a transaction whose executing query has no query statistics,
    // e.g. a routed/child query that never started executing on its own
    val userAuthSubject = mock[AuthSubject]
    val txHandle = mock[KernelTransactionHandle]
    when(txHandle.subject()).thenReturn(userAuthSubject)

    // The snapshot must be present with null statistics
    val query = mock[ExecutingQuery]
    when(txHandle.executingQuery()).thenReturn(util.Optional.of(query))
    val querySnapshot = mock[QuerySnapshot]
    when(query.snapshot()).thenReturn(querySnapshot)
    when(querySnapshot.queryStatistics()).thenReturn(null)
    // Same transaction sequence number on the handle and the snapshot so the
    // query is not treated as an inner query, which would also skip getQueryProgress
    when(txHandle.getTransactionSequenceNumber).thenReturn(1L)
    when(querySnapshot.parentTransactionSequenceNumber()).thenReturn(-1L)
    when(querySnapshot.transactionSequenceNumber()).thenReturn(1L)

    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set.empty[KernelTransactionHandle].asJava)

    // When
    val yieldColumns = List(
      CommandYieldColumn(
        ShowTransactionsClause.currentQueryProgressColumn,
        ShowTransactionsClause.currentQueryProgressColumn
      )
    )
    val showTx = ShowTransactionsCommand(None, defaultColumns, yieldColumns, CypherVersion.Cypher25)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 1
    result.head(ShowTransactionsClause.currentQueryProgressColumn) should be(Values.NO_VALUE)
  }

  test("show transactions should give back correct values with Cypher 5") {
    // Set-up which transactions are executing:
    val (txHandle1, txHandle2, txHandle3) = setupTxHandles()
    when(userTxRegistry.executingTransactions).thenReturn(Set(txHandle1, txHandle2).asJava)
    when(systemTxRegistry.executingTransactions).thenReturn(Set(txHandle3).asJava)

    // When
    val showTx = ShowTransactionsCommand(None, allColumns, List.empty, CypherVersion.Cypher5)()
    val result = showTx.originalNameRows(queryState, initialCypherRow).toList

    // Then
    result should have size 3
    val sortedResult = result.sortBy(m => m("transactionId").asInstanceOf[StringValue].stringValue())
    checkResult(
      sortedResult.head,
      txId = tx1,
      database = userDbName,
      queryId = "",
      connectionId = "",
      clientAddress = "",
      username = username,
      currentQuery = "",
      startTime = Values.stringValue("1970-01-01T00:00:00.5Z"),
      status = "Terminated with reason: Status.Code[Neo.ClientError.Transaction.TransactionTimedOut]",
      elapsedTime = Values.durationValue(Duration.ofMillis(-1L)),
      outerTxId = "",
      metaData = VirtualValues.EMPTY_MAP,
      params = VirtualValues.EMPTY_MAP,
      planner = "",
      runtime = "",
      indexes = List.empty[AnyValue],
      queryStartTime = Values.stringValue(""),
      protocol = "embedded",
      requestUri = Some(null),
      queryStatus = "",
      statusDetails = "",
      resourceInfo = VirtualValues.EMPTY_MAP,
      activeLockCount = 0L,
      queryActiveLockCount = Values.NO_VALUE,
      cpuTime = Values.NO_VALUE,
      waitTime = Values.durationValue(Duration.ofMillis(-1L)),
      idleTime = Values.NO_VALUE,
      queryElapsedTime = Values.NO_VALUE,
      queryCpuTime = Values.NO_VALUE,
      queryWaitTime = Values.NO_VALUE,
      queryIdleTime = Values.NO_VALUE,
      queryAllocatedBytes = Values.NO_VALUE,
      allocatedDirectBytes = Values.NO_VALUE,
      estimatedUsedHeapMemory = Values.NO_VALUE,
      pageHits = 0L,
      pageFaults = 0L,
      queryPageHits = Values.NO_VALUE,
      queryPageFaults = Values.NO_VALUE,
      startOfInitStackTrace = "java.lang.Throwable: Transaction initialization stacktrace."
    )
    checkResult(
      sortedResult(1),
      txId = tx2,
      database = userDbName,
      queryId = "query-2",
      connectionId = "",
      clientAddress = "",
      username = AuthSubject.AUTH_DISABLED.executingUser(),
      currentQuery = "MATCH (n:IndexedLabel {indexedProperty:3}) RETURN n",
      startTime = Values.stringValue("1970-01-01T00:00:01.5Z"),
      status = s"Blocked by: [$tx3]",
      elapsedTime = Values.durationValue(Duration.ofMillis(1000L)),
      outerTxId = s"$userDbName-transaction-2",
      metaData = VirtualValues.EMPTY_MAP,
      params = VirtualValues.EMPTY_MAP,
      planner = "COST",
      runtime = "PIPELINED",
      indexes = List[AnyValue](VirtualValues.map(
        Array("indexType", "entityType", "identifier", "labelId", "label", "propertyKey"),
        Array(
          Values.stringValue("SCHEMA INDEX"),
          Values.stringValue("NODE"),
          Values.stringValue("n"),
          Values.stringValue("0"),
          Values.stringValue("IndexedLabel"),
          Values.stringValue("indexedProperty")
        )
      )),
      queryStartTime = Values.stringValue("1970-01-01T00:00:01.502Z"),
      protocol = "",
      requestUri = Some(null),
      queryStatus = "running",
      statusDetails = "",
      resourceInfo = VirtualValues.EMPTY_MAP,
      activeLockCount = 1L,
      queryActiveLockCount = Values.longValue(1L),
      cpuTime = Values.durationValue(Duration.ofMillis(90L)),
      waitTime = Values.durationValue(Duration.ofMillis(3L)),
      idleTime = Values.durationValue(Duration.ofMillis(6L)),
      queryElapsedTime = DurationValue.ZERO,
      queryCpuTime = DurationValue.ZERO,
      queryWaitTime = DurationValue.ZERO,
      queryIdleTime = DurationValue.ZERO,
      queryAllocatedBytes = Values.longValue(50L),
      allocatedDirectBytes = Values.longValue(55L),
      estimatedUsedHeapMemory = Values.longValue(10L),
      pageHits = 7L,
      pageFaults = 2L,
      queryPageHits = Values.longValue(5L),
      queryPageFaults = Values.longValue(1L),
      startOfInitStackTrace = ""
    )
    checkResult(
      sortedResult(2),
      txId = tx3,
      database = systemDbName,
      queryId = "query-3",
      connectionId = "testConnection",
      clientAddress = "127.0.0.1:56789",
      username = username,
      currentQuery = "CREATE ROLE $name",
      startTime = Values.stringValue("1970-01-01T00:00:00.042Z"),
      status = "Running",
      elapsedTime = Values.durationValue(Duration.ofMillis(300L)),
      outerTxId = "",
      metaData = VirtualValues.map(Array("key"), Array(Values.stringValue("value"))),
      params = VirtualValues.map(Array("name"), Array(Values.stringValue("Foo"))),
      planner = "ADMINISTRATION",
      runtime = "SYSTEM",
      indexes = List.empty[AnyValue],
      queryStartTime = Values.stringValue("1970-01-01T00:00:00.042Z"),
      protocol = "bolt",
      requestUri = "127.0.0.1:7687",
      queryStatus = "running",
      statusDetails = "I'm a status detail string",
      resourceInfo = VirtualValues.map(Array("key"), Array(Values.stringValue("value"))),
      activeLockCount = 2L,
      queryActiveLockCount = Values.longValue(2L),
      cpuTime = DurationValue.ZERO,
      waitTime = DurationValue.ZERO,
      idleTime = DurationValue.ZERO,
      queryElapsedTime = Values.durationValue(Duration.ofMillis(2L)),
      queryCpuTime = Values.NO_VALUE,
      queryWaitTime = DurationValue.ZERO,
      queryIdleTime = Values.NO_VALUE,
      queryAllocatedBytes = Values.longValue(0L),
      allocatedDirectBytes = Values.longValue(0L),
      estimatedUsedHeapMemory = Values.longValue(0L),
      pageHits = 0L,
      pageFaults = 0L,
      queryPageHits = Values.longValue(0L),
      queryPageFaults = Values.longValue(0L),
      startOfInitStackTrace = ""
    )
  }
}
