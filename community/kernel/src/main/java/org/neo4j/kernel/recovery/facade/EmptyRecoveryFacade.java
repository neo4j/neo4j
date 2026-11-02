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
package org.neo4j.kernel.recovery.facade;

import java.io.IOException;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.kernel.impl.api.ChunkedTransactionTracker;
import org.neo4j.kernel.recovery.IncompleteTransactionAction;
import org.neo4j.kernel.recovery.RecoveryMode;
import org.neo4j.wal.enveloped.EnvelopedWALService;

class EmptyRecoveryFacade implements RecoveryFacade {
    static RecoveryFacade INSTANCE = new EmptyRecoveryFacade();

    private EmptyRecoveryFacade() {}

    @Override
    public void performRecovery(
            DatabaseLayout layout,
            RecoveryCriteria recoveryCriteria,
            RecoveryFacadeMonitor recoveryFacadeMonitor,
            RecoveryMode recoveryMode,
            ChunkedTransactionTracker chunkedTransactionTracker,
            IncompleteTransactionAction incompleteTransactionAction,
            EnvelopedWALService externallyAppendedLog)
            throws IOException {
        // noop
    }

    @Override
    public void performRecovery(
            DatabaseLayout databaseLayout,
            IncompleteTransactionAction incompleteTransactionAction,
            ChunkedTransactionTracker chunkedTransactionTracker,
            EnvelopedWALService externallyAppendedLog)
            throws IOException {}

    @Override
    public void performRecovery(
            DatabaseLayout databaseLayout,
            RecoveryFacadeMonitor monitor,
            RecoveryMode mode,
            ChunkedTransactionTracker chunkedTransactionTracker)
            throws IOException {
        // noop
    }

    @Override
    public void performRecovery(
            DatabaseLayout databaseLayout,
            RecoveryCriteria recoveryCriteria,
            RecoveryFacadeMonitor monitor,
            IncompleteTransactionAction incompleteTransactionAction)
            throws IOException {
        // noop
    }

    @Override
    public void forceRecovery(
            DatabaseLayout databaseLayout,
            RecoveryFacadeMonitor monitor,
            RecoveryMode recoveryMode,
            IncompleteTransactionAction incompleteTransactionAction) {
        // noop
    }
}
