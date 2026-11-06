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
package org.neo4j.internal.blockformat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.jfrevent.ValidationErrorEvent;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.impl.locking.LockClientStoppedException;
import org.neo4j.kernel.impl.locking.LockManager;
import org.neo4j.kernel.impl.monitoring.TransactionMonitor;
import org.neo4j.lock.LockTracer;
import org.neo4j.storageengine.api.txstate.validation.TransactionConflictException;
import org.neo4j.storageengine.api.txstate.validation.ValidationLockDumper;
import org.neo4j.string.Mask;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.VectorValue;

@TestDirectoryExtension
class BlockTransactionCommandValidatorTest {
    @Inject
    private TestDirectory directory;

    @Test
    void propagatesTransactionTerminationWithoutWrappingItInConflict() {
        var validator = newValidator();
        var lockClient = mock(LockManager.Client.class);
        var terminated = LockClientStoppedException.lockClientStopped(lockClient);

        assertThatThrownBy(() -> validator.validate(
                        List.of(new ThrowingCommand(terminated)),
                        CursorContext.NULL_CONTEXT,
                        lockClient,
                        LockTracer.NONE,
                        ValidationLockDumper.EMPTY_DUMPER))
                .isSameAs(terminated);
    }

    @Test
    void passesThroughTransactionConflictUnwrapped() {
        var validator = newValidator();
        var conflict = TransactionConflictException.transactionConflict(new IOException("conflict"));

        assertThatThrownBy(() -> validator.validate(
                        List.of(new ThrowingCommand(conflict)),
                        CursorContext.NULL_CONTEXT,
                        mock(LockManager.Client.class),
                        LockTracer.NONE,
                        ValidationLockDumper.EMPTY_DUMPER))
                .isSameAs(conflict);
    }

    @Test
    void wrapsUnexpectedExceptionsInConflict() throws IOException {
        var validator = newValidator();
        var failure = new RuntimeException("unexpected");
        Path dump = directory.file("validation.jfr");

        try (Recording recording = new Recording()) {
            recording.start();
            assertThatThrownBy(() -> validator.validate(
                            List.of(new ThrowingCommand(failure)),
                            CursorContext.NULL_CONTEXT,
                            mock(LockManager.Client.class),
                            LockTracer.NONE,
                            ValidationLockDumper.EMPTY_DUMPER))
                    .isInstanceOf(TransactionConflictException.class)
                    .cause()
                    .isSameAs(failure);
            recording.dump(dump);
        }

        long thread = Thread.currentThread().threadId();
        assertThat(RecordingFile.readAllEvents(dump))
                .filteredOn(event -> event.getEventType().getName().equals(ValidationErrorEvent.NAME)
                        && event.getThread().getJavaThreadId() == thread)
                .singleElement()
                .satisfies(event ->
                        assertThat(event.getClass("cause").getName()).isEqualTo(RuntimeException.class.getName()));
    }

    @Test
    void storeIdCalculationChecksOut() {
        var allActualStoreIds = Stream.concat(
                        Arrays.stream(BlockCursorTypes.values()),
                        Arrays.stream(Vector.CoordinateType.values())
                                .flatMap(coordinateType -> IntStream.range(
                                                VectorValue.MIN_VECTOR_DIMENSIONS,
                                                VectorValue.MAX_VECTOR_DIMENSIONS + 1)
                                        .mapToObj(dimension -> new VectorStoreIdType(coordinateType, dimension))))
                .map(o -> switch (o) {
                    case BlockCursorTypes type -> BlockTransactionCommandValidator.storeId(type);
                    case VectorStoreIdType type -> BlockTransactionCommandValidator.storeId(type);
                    default -> throw new IllegalStateException("Unexpected value: " + o);
                })
                .toList();
        var allExpectedStoreIds =
                IntStream.range(0, allActualStoreIds.size()).boxed().toList();

        assertThat(allActualStoreIds).containsExactlyInAnyOrderElementsOf(allExpectedStoreIds);
    }

    private static BlockTransactionCommandValidator newValidator() {
        return new BlockTransactionCommandValidator(
                mock(Stores.class), Config.defaults(), mock(TransactionMonitor.class), INSTANCE);
    }

    private static class ThrowingCommand extends BlockCommand {
        private final RuntimeException failure;

        ThrowingCommand(RuntimeException failure) {
            super(null);
            this.failure = failure;
        }

        @Override
        public boolean accept(Dispatcher applier) {
            throw failure;
        }

        @Override
        public String toString(Mask mask) {
            return "ThrowingCommand";
        }
    }
}
