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
package org.neo4j.procedure.builtin.routing;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.dbms.routing.RoutingException;
import org.neo4j.dbms.routing.RoutingResult;
import org.neo4j.dbms.routing.RoutingService;
import org.neo4j.internal.kernel.api.connectioninfo.RoutingInfo;
import org.neo4j.internal.kernel.api.exceptions.ProcedureException;
import org.neo4j.internal.kernel.api.security.SecurityContext;
import org.neo4j.kernel.api.procedure.Context;
import org.neo4j.kernel.impl.coreapi.InternalTransaction;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.values.AnyValue;
import org.neo4j.values.virtual.MapValue;

class GetRoutingTableProcedureTest {
    private RoutingService routingService;
    private GetRoutingTableProcedure procedure;

    @BeforeEach
    void setUp() throws RoutingException {
        routingService = mock(RoutingService.class);
        when(routingService.route(any(), any(), any(), any(), eq(false)))
                .thenReturn(new RoutingResult(List.of(), List.of(), List.of(), 0));
        procedure = new GetRoutingTableProcedure(
                routingService,
                GetRoutingTableProcedure.createSignature(GetRoutingTableProcedure.DEFAULT_NAMESPACE)
                        .build(),
                NullLogProvider.getInstance());
    }

    @Test
    void shouldPassTheConnectionRoutingContextToTheService() throws ProcedureException, RoutingException {
        var connectionContext = Map.of("address", "db.example:7687", "policy", "tagged");

        procedure.apply(
                contextWith(new RoutingInfo(RoutingInfo.AccessMode.READ, connectionContext)), arguments(), null);

        verify(routingService).route(eq("neo4j"), any(), eq(MapValue.EMPTY), eq(connectionContext), eq(false));
    }

    @Test
    void shouldPassAnEmptyConnectionContextWithoutRoutingInfo() throws ProcedureException, RoutingException {
        procedure.apply(contextWith(null), arguments(), null);

        verify(routingService).route(eq("neo4j"), any(), eq(MapValue.EMPTY), eq(Map.of()), eq(false));
    }

    @Test
    void shouldPassAnEmptyConnectionContextWithoutTransaction() throws ProcedureException, RoutingException {
        var context = mock(Context.class);
        when(context.securityContext()).thenReturn(SecurityContext.AUTH_DISABLED);

        procedure.apply(context, arguments(), null);

        verify(routingService).route(eq("neo4j"), any(), eq(MapValue.EMPTY), eq(Map.of()), eq(false));
    }

    private static AnyValue[] arguments() {
        return new AnyValue[] {MapValue.EMPTY, stringValue("neo4j")};
    }

    private static Context contextWith(RoutingInfo routingInfo) {
        var context = mock(Context.class);
        when(context.securityContext()).thenReturn(SecurityContext.AUTH_DISABLED);
        var transaction = mock(InternalTransaction.class);
        when(transaction.routingInfo()).thenReturn(routingInfo);
        when(context.internalTransactionOrNull()).thenReturn(transaction);
        return context;
    }
}
