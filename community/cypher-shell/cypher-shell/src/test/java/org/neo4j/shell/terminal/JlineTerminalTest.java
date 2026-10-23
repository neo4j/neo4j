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
package org.neo4j.shell.terminal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.impl.history.DefaultHistory;
import org.jline.terminal.Terminal;
import org.jline.terminal.impl.DumbTerminal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.shell.completions.DbInfo;
import org.neo4j.shell.exception.UserInterruptException;
import org.neo4j.shell.parser.ShellStatementParser;
import org.neo4j.shell.printer.AnsiFormattedText;
import org.neo4j.shell.printer.Printer;

/**
 * {@code TerminalBuilder.streams(in, out)} always produces an {@code ExternalTerminal}, even when "dumb" is
 * requested (see {@code ExecTerminalProvider.newTerminal}) - a genuine {@code DumbTerminal} only exists via its
 * own constructor, used directly here.
 */
class JlineTerminalTest {
    @Test
    void maskedPromptOnGenuineDumbTerminalCanBeInterrupted(@TempDir Path tempDir) throws Exception {
        // A fifo blocks like a real pty fd; a PipedInputStream wouldn't exercise this (it wakes on interrupt).
        assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        var fifo = tempDir.resolve("fifo");
        var mkfifo = new ProcessBuilder("mkfifo", fifo.toString()).start();
        assertThat(mkfifo.waitFor()).isZero();

        // A fifo's read end blocks until a writer opens it, so open the write end on a background thread.
        var keepOpen = new AtomicReference<OutputStream>();
        var writerThread = new Thread(() -> {
            try {
                keepOpen.set(new FileOutputStream(fifo.toFile()));
            } catch (Exception ignored) {
            }
        });
        writerThread.setDaemon(true);
        writerThread.start();

        var in = new FileInputStream(fifo.toFile());
        try {
            var dumbTerminal = new DumbTerminal(in, OutputStream.nullOutputStream());

            var jLineReader = LineReaderBuilder.builder()
                    .terminal(dumbTerminal)
                    .parser(new StatementJlineParser(new ShellStatementParser()))
                    .expander(new JlineTerminal.EmptyExpander())
                    .history(new DefaultHistory())
                    .build();

            var terminal = new JlineTerminal(
                    jLineReader,
                    true,
                    mock(Printer.class),
                    SimplePrompt::defaultPrompt,
                    Duration.ZERO,
                    Duration.ZERO,
                    mock(DbInfo.class),
                    new ActivityListener(),
                    () -> fail("exit must not be called without an idle timeout"));
            var reader = terminal.read();

            var result = new AtomicReference<Object>();
            Thread t = new Thread(() -> {
                try {
                    result.set(reader.simplePrompt("password: ", true));
                } catch (Exception e) {
                    result.set(e);
                }
            });
            t.setDaemon(true);
            t.start();

            // Poll until genuinely blocked before raising the signal, so it isn't delivered before the handler
            // is installed.
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (t.getState() != Thread.State.WAITING && t.getState() != Thread.State.TIMED_WAITING) {
                assertThat(System.nanoTime()).isLessThan(deadline);
                Thread.sleep(10);
            }

            dumbTerminal.raise(Terminal.Signal.INT);
            t.join(5000);

            assertThat(result.get()).isInstanceOf(UserInterruptException.class);
        } finally {
            // Join before reading keepOpen: open() returning doesn't mean writerThread has set it yet. Close
            // the writer before the reader - closing a fifo's read end with its write end still open can
            // deadlock close() on some platforms.
            writerThread.join();
            var out = keepOpen.get();
            if (out != null) {
                out.close();
            }
            in.close();
        }
    }

    @Test
    void closedTerminalErrorIsNotReportedOnceIdleTimeoutStartsExit() throws Exception {
        assertReadLoopParksOnExit(() -> {
            throw new IllegalStateException("Terminal has been closed");
        });
    }

    @Test
    void lineReadBeforeIdleTimeoutClosesTerminalIsNotReported() throws Exception {
        assertReadLoopParksOnExit(() -> "RETURN 1;");
    }

    @Test
    void closedTerminalErrorIsStillReportedWithoutIdleTimeoutExit() throws Exception {
        var lineReader = mockLineReader();
        var closed = new IllegalStateException("Terminal has been closed");
        when(lineReader.readLine(anyString(), any(), any())).thenThrow(closed);

        var terminal = new JlineTerminal(
                lineReader,
                true,
                mock(Printer.class),
                SimplePrompt::defaultPrompt,
                Duration.ZERO,
                Duration.ZERO,
                mock(DbInfo.class),
                new ActivityListener(),
                () -> fail("exit must not be called without an idle timeout"));
        try {
            assertThat(catchThrowable(() -> terminal.read().readStatement(prompt())))
                    .isSameAs(closed);
        } finally {
            terminal.close();
        }
    }

    private interface ReadOutcome {
        String read() throws Exception;
    }

    /**
     * A read that finishes after the idle timeout has started the exit must neither return nor throw: the process
     * is going away and the read loop would otherwise print a closed-terminal error to the user.
     */
    private static void assertReadLoopParksOnExit(ReadOutcome outcome) throws Exception {
        var lineReader = mockLineReader();
        var readStarted = new CountDownLatch(1);
        var exitStarted = new CountDownLatch(1);
        when(lineReader.readLine(anyString(), any(), any())).thenAnswer(invocation -> {
            readStarted.countDown();
            if (!exitStarted.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Idle timeout never fired");
            }
            return outcome.read();
        });

        var terminal = new JlineTerminal(
                lineReader,
                true,
                mock(Printer.class),
                SimplePrompt::defaultPrompt,
                Duration.ofMillis(200),
                Duration.ofMillis(100),
                mock(DbInfo.class),
                new ActivityListener(),
                exitStarted::countDown);
        var reported = new AtomicReference<Object>();
        var readingThread = new Thread(() -> {
            try {
                reported.set(terminal.read().readStatement(prompt()));
            } catch (Throwable t) {
                reported.set(t);
            }
        });
        readingThread.setDaemon(true);
        readingThread.start();

        try {
            assertThat(readStarted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(exitStarted.await(5, TimeUnit.SECONDS)).isTrue();

            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (readingThread.getState() != Thread.State.WAITING) {
                assertThat(readingThread.isAlive()).isTrue();
                assertThat(System.nanoTime()).isLessThan(deadline);
                Thread.sleep(10);
            }

            assertThat(reported.get()).isNull();
        } finally {
            readingThread.interrupt();
            readingThread.join(5000);
            terminal.close();
        }
    }

    private static LineReader mockLineReader() {
        var lineReader = mock(LineReader.class);
        when(lineReader.getTerminal()).thenReturn(mock(Terminal.class));
        when(lineReader.getParser()).thenReturn(new StatementJlineParser(new ShellStatementParser()));
        return lineReader;
    }

    private static AnsiFormattedText prompt() {
        return AnsiFormattedText.s().append("neo4j@neo4j> ");
    }
}
