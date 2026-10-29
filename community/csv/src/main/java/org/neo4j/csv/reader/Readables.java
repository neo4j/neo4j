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
package org.neo4j.csv.reader;

import static org.neo4j.cloud.storage.StorageSettingsDeclaration.adaptPathForSampling;
import static org.neo4j.csv.reader.BufferedCharSeeker.isEolChar;
import static org.neo4j.csv.reader.CharReadable.EMPTY;

import java.io.BufferedInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackInputStream;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;
import org.neo4j.cloud.storage.StoragePath;
import org.neo4j.cloud.storage.StorageUtils;
import org.neo4j.collection.RawIterator;
import org.neo4j.function.IOFunction;
import org.neo4j.function.ThrowingFunction;

/**
 * Means of instantiating common {@link CharReadable} instances.
 * <br>
 * There are support for compressed files as well for those methods accepting a {@link Path} argument.
 * <ol>
 * <li>ZIP: is both an archive and a compression format. In many cases the order of files
 * is important and for a ZIP archive with multiple files, the order of the files are whatever the order
 * set by the tool that created the ZIP archive. Therefore only single-file-zip files are supported.
 * The single file in the given ZIP archive will be decompressed on the fly, while reading.</li>
 * <li>GZIP: is only a compression format and so will be decompressed on the fly, while reading.</li>
 * </ol>
 */
public class Readables {
    private Readables() {
        throw new AssertionError("No instances allowed");
    }

    public static CharReadable wrap(final InputStream stream, final String sourceName, Charset charset, Path file)
            throws IOException {
        return wrap(stream, sourceName, charset, 0, file);
    }

    /**
     * Wraps a {@link InputStream} in a {@link CharReadable}.
     *
     * @param stream {@link Reader} to wrap.
     * @param sourceName name or description of the source of the stream.
     * @param charset {@link Charset} to use for reading.
     * @param length total number of bytes provided by the reader.
     * @return a {@link CharReadable} for the {@link Reader}.
     * @throws IOException on I/O error.
     */
    public static CharReadable wrap(
            final InputStream stream, final String sourceName, Charset charset, long length, Path file)
            throws IOException {
        byte[] bytes = new byte[Magic.longest()];
        PushbackInputStream pushbackStream = new PushbackInputStream(stream, bytes.length);
        Charset usedCharset = charset;
        int read = stream.read(bytes);
        if (read >= 0) {
            bytes = read < bytes.length ? Arrays.copyOf(bytes, read) : bytes;
            Magic magic = Magic.of(bytes);
            int excessiveBytes = read;
            if (magic.impliesEncoding()) {
                // Unread the diff between the BOM and the longest magic we gathered bytes for
                excessiveBytes -= magic.length();
                usedCharset = magic.encoding();
            }
            pushbackStream.unread(bytes, read - excessiveBytes, excessiveBytes);

            if (magic == Magic.ZIP) {
                return zipReadable(pushbackStream, usedCharset, sourceName, file);
            } else if (magic == Magic.GZIP) {
                return gzipReadable(pushbackStream, usedCharset, sourceName, length, file);
            }
        }

        return readable(pushbackStream, usedCharset, sourceName, length, file);
    }

    public static CharReadable wrap(String sourceDescription, String data) {
        // A string is not backed by a path. Test-only.
        return wrap(sourceDescription, new StringReader(data), data.length(), null);
    }

    public static CharReadable wrap(String data) {
        // A string is not backed by a path. Test-only.
        return wrap(new StringReader(data), data.length(), null);
    }

    /**
     * Wraps a {@link Reader} in a {@link CharReadable}.
     * Remember that the {@link Reader#toString()} must provide a description of the data source.
     * Uses {@link Reader#toString()} as the source description.
     *
     * @param reader {@link Reader} to wrap.
     * @param length total number of bytes provided by the reader.
     * @return a {@link CharReadable} for the {@link Reader}.
     */
    public static CharReadable wrap(Reader reader, long length, Path file) {
        return wrap(reader.toString(), reader, length, file);
    }

    /**
     * Wraps a {@link Reader} in a {@link CharReadable}.
     * Remember that the {@link Reader#toString()} must provide a description of the data source.
     *
     * @param reader {@link Reader} to wrap.
     * @param length total number of bytes provided by the reader.
     * @return a {@link CharReadable} for the {@link Reader}.
     */
    public static CharReadable wrap(String sourceDescription, Reader reader, long length, Path file) {
        return new WrappedCharReadable(length, reader, sourceDescription, file);
    }

    private record FromFile(Charset charset, boolean readIsForSampling) implements IOFunction<Path, CharReadable> {
        @Override
        public CharReadable apply(final Path path) throws IOException {
            MagicInputStream input = MagicInputStream.create(adaptPath(path));
            String sourceName = StorageUtils.toString(path.toAbsolutePath());
            if (input.magic() == Magic.ZIP) {
                return input.isDefaultFileSystemBased()
                        ? zipReadableFromFile(input.path(), charset, sourceName)
                        : zipReadable(input, charset, sourceName, input.path());
            } else if (input.magic() == Magic.GZIP) {
                return gzipReadable(input, charset, sourceName, Files.size(path), input.path());
            } else {
                return readableWithEncoding(input, charset, sourceName);
            }
        }

        private Path adaptPath(Path path) {
            return adaptForSampling(path, readIsForSampling);
        }
    }

    /**
     * Adapts {@code path} for sampling-optimised reads when {@code readIsForSampling} is set and the path is a
     * cloud {@link StoragePath}. Otherwise returns {@code path} unchanged.
     */
    public static Path adaptForSampling(Path path, boolean readIsForSampling) {
        return readIsForSampling && path instanceof StoragePath sp ? adaptPathForSampling(sp) : path;
    }

    private static CharReadable zipReadable(InputStream input, Charset charset, String sourceName, Path file)
            throws IOException {
        // can't use ZipFile unfortunately as the (storage) Path implementation would throw on a toFile call :-(
        final var stream = new ZipInputStream(input);

        ZipEntry entry;
        while ((entry = stream.getNextEntry()) != null) {
            if (entry.isDirectory() || invalidZipEntry(entry.getName())) {
                continue;
            }

            return readable(stream, charset, sourceName, entry.getSize(), file);
        }

        stream.close();
        throw new IllegalStateException("Couldn't find zip entry when opening the stream at " + sourceName);
    }

    private static CharReadable zipReadableFromFile(Path path, Charset charset, String sourceName) throws IOException {
        try (var zipFile = new ZipFile(path.toFile())) {
            final var entry = getSingleSuitableEntry(zipFile);
            return readable(openZipInputStream(path, entry), charset, sourceName, entry.getSize(), path);
        }
    }

    /**
     * Wraps the given {@code raw} stream in a stream that decompresses its contents on the fly, according to
     * the given compression {@link Magic}.
     * <p>
     * ZIP is an archive format: the returned stream is advanced to the first suitable entry (see
     * {@link #getSingleSuitableEntry(ZipFile)} for which entries are unsuitable), without validating that it
     * is the only one.
     *
     * @param raw stream of the raw, compressed bytes.
     * @param compression compression format of {@code raw}, either {@link Magic#GZIP} or {@link Magic#ZIP}.
     * @param sourceName name or description of the source, used in error messages.
     * @return a stream of the decompressed bytes.
     * @throws IOException on I/O error, or when a ZIP archive contains no suitable entry.
     */
    public static InputStream decompressingStream(InputStream raw, Magic compression, String sourceName)
            throws IOException {
        if (compression == Magic.GZIP) {
            return new GZIPInputStream(raw);
        }
        if (compression == Magic.ZIP) {
            ZipInputStream stream = new ZipInputStream(raw);
            ZipEntry entry;
            while ((entry = stream.getNextEntry()) != null) {
                if (!entry.isDirectory() && !invalidZipEntry(entry.getName())) {
                    return stream;
                }
            }
            stream.close();
            throw new IllegalStateException("Couldn't find zip entry when opening the stream at " + sourceName);
        }
        throw new IllegalArgumentException("Unsupported compression format: " + compression);
    }

    private static CharReadable gzipReadable(
            InputStream input, Charset charset, String sourceName, long fileSize, Path file) throws IOException {
        // GZIP isn't an archive like ZIP, so this is purely data that is compressed.
        // Although a very common way of compressing with GZIP is to use TAR which can combine many files into one
        // blob, which is then compressed. If that's the case then the data will look like garbage and the reader
        // will fail for whatever it will be used for.
        // TODO add tar support
        LongSupplier[] bytesReadFromCompressedSource = new LongSupplier[1];
        GZIPInputStream zipStream = new GZIPInputStream(input) {
            {
                // Access GZIPInputStream's internal Inflater instance and make number of bytes read available
                // to the returned CharReadable below.
                bytesReadFromCompressedSource[0] = inf::getBytesRead;
            }
        };

        // For GZIP there's no reliable way of getting the decompressed file size w/o decompressing the whole file,
        // therefore this compression ratio estimation mechanic is put in place such that at any given time the
        // reader can be queried about its observed compression ratio and the longer the reader goes the more
        // accurate it gets.
        return new WrappedCharReadable(fileSize, reader(zipStream, charset, sourceName), sourceName, file) {
            @Override
            public float compressionRatio() {
                long decompressedPosition = position();
                long compressedPosition = bytesReadFromCompressedSource[0].getAsLong();
                return (float) ((double) compressedPosition / decompressedPosition);
            }
        };
    }

    private static CharReadable readableWithEncoding(MagicInputStream input, Charset defaultCharset, String sourceName)
            throws IOException {
        final var magic = input.magic();
        var usedCharset = defaultCharset;
        if (magic.impliesEncoding()) {
            // Read (and skip) the magic (BOM in this case) from the file we're returning out
            long skip = input.skip(magic.length());
            if (skip != magic.length()) {
                throw new IOException(
                        "Unable to skip " + magic.length() + " bytes, only able to skip " + skip + " bytes.");
            }
            usedCharset = magic.encoding();
        }

        return readable(input, usedCharset, sourceName, Files.size(input.path()), input.path());
    }

    private static Reader reader(InputStream input, Charset charset, String sourceName) {
        return new InputStreamReader(input, charset) {
            @Override
            public String toString() {
                return sourceName;
            }
        };
    }

    private static CharReadable readable(InputStream input, Charset charset, String sourceName, long size, Path file) {
        return wrap(reader(input, charset, sourceName), size, file);
    }

    private static ZipInputStream openZipInputStream(Path path, ZipEntry entry) throws IOException {
        var stream = new ZipInputStream(new BufferedInputStream(new FileInputStream(path.toFile())));
        ZipEntry readEntry;
        while ((readEntry = stream.getNextEntry()) != null) {
            if (!readEntry.isDirectory() && readEntry.getName().equals(entry.getName())) {
                return stream;
            }
        }
        stream.close();
        throw new IllegalStateException(
                "Couldn't find zip entry with name " + entry.getName() + " when opening it as a stream");
    }

    /**
     * Finds the single suitable entry of the given zip archive. Entries are unsuitable if they are
     * directories or hidden/tool-specific files (e.g. {@code __MACOSX}).
     *
     * @return the single suitable entry.
     * @throws IOException if the archive contains no suitable entry, or more than one.
     */
    public static ZipEntry getSingleSuitableEntry(ZipFile zipFile) throws IOException {
        List<String> unsuitableEntries = new ArrayList<>();
        Enumeration<? extends ZipEntry> enumeration = zipFile.entries();
        ZipEntry found = null;
        while (enumeration.hasMoreElements()) {
            ZipEntry entry = enumeration.nextElement();
            if (entry.isDirectory() || invalidZipEntry(entry.getName())) {
                unsuitableEntries.add(entry.getName());
                continue;
            }

            if (found != null) {
                throw new IOException("Multiple suitable files found in zip file " + zipFile.getName() + ", at least "
                        + found.getName() + " and " + entry.getName()
                        + ". Only a single file per zip file is supported");
            }
            found = entry;
        }

        if (found == null) {
            throw new IOException("No suitable file found in zip file " + zipFile.getName() + "."
                    + (!unsuitableEntries.isEmpty()
                            ? " Although found these unsuitable entries " + unsuitableEntries
                            : ""));
        }
        return found;
    }

    private static boolean invalidZipEntry(String name) {
        return name.contains("__MACOSX") || name.startsWith(".") || name.contains("/.");
    }

    public static RawIterator<CharReadable, IOException> individualFiles(
            Configuration config, Charset charset, Path... files) {
        return iterator(new FromFile(charset, config.readIsForSampling()), files);
    }

    public static CharReadable files(Charset charset, Path... files) throws IOException {
        IOFunction<Path, CharReadable> opener = new FromFile(charset, false);
        return switch (files.length) {
            case 0 -> EMPTY;
            case 1 -> opener.apply(files[0]);
            default -> new MultiReadable(iterator(opener, files));
        };
    }

    @SafeVarargs
    public static <IN, OUT> RawIterator<OUT, IOException> iterator(
            ThrowingFunction<IN, OUT, IOException> converter, IN... items) {
        if (items.length == 0) {
            throw new IllegalStateException("No source items specified");
        }

        return new RawIterator<>() {
            private int cursor;

            @Override
            public boolean hasNext() {
                return cursor < items.length;
            }

            @Override
            public OUT next() throws IOException {
                if (!hasNext()) {
                    throw new IllegalStateException();
                }
                return converter.apply(items[cursor++]);
            }
        };
    }

    public static char[] extractFirstLineFrom(CharReadable source) throws IOException {
        return extractFirstLineFrom((into, offset) -> source.read(into, offset, 1) > 0);
    }

    public static char[] extractFirstLineFrom(char[] data, int offset, int length) {
        try {
            return extractFirstLineFrom((into, intoOffset) -> {
                if (intoOffset < length) {
                    into[intoOffset] = data[offset + intoOffset];
                    return true;
                }
                return false;
            });
        } catch (IOException e) {
            // Will not happen because we're reading from an array
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Extracts the first line, i.e characters until the first newline or end of stream.
     * Reads one character at a time to be sure not to read too far ahead. The stream is left
     * in a state of either exhausted or at the beginning of the next line of data.
     *
     * @param source {@link CharReadable} to read from.
     * @return char[] containing characters until the first newline character or end of stream.
     * @throws IOException on I/O reading error.
     */
    public static char[] extractFirstLineFrom(CharSupplier source) throws IOException {
        char[] result = new char[100];
        int cursor = 0;
        boolean foundEol;
        do {
            // Grow on demand
            if (cursor >= result.length) {
                result = Arrays.copyOf(result, cursor * 2);
            }

            // Read one character
            if (!source.next(result, cursor)) {
                break;
            }
            foundEol = isEolChar(result[cursor]);
            if (!foundEol) {
                cursor++;
            }
        } while (!foundEol);
        return Arrays.copyOf(result, cursor);
    }

    public interface CharSupplier {
        boolean next(char[] into, int offset) throws IOException;
    }
}
