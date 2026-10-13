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
package org.neo4j.procedure.impl;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.zip.ZipException;
import java.util.zip.ZipFile;
import org.neo4j.configuration.GraphDatabaseInternalSettings.ProcedureClassPreloading;
import org.neo4j.internal.kernel.api.exceptions.ProcedureException;
import org.neo4j.kernel.extension.ExtensionFactory;
import org.neo4j.logging.InternalLog;
import org.neo4j.procedure.Procedure;
import org.neo4j.procedure.UserAggregationFunction;
import org.neo4j.procedure.UserAggregationResult;
import org.neo4j.procedure.UserAggregationUpdate;
import org.neo4j.procedure.UserFunction;
import org.neo4j.util.VisibleForTesting;

/**
 * This class provide child-first delegated classloading for JARs that do not inject state into the DBMS.
 * <p>
 * The classloader uses a simple heuristic to determine if the JARs inject state or not. It checks the archive for presence of the file
 * META-INF/services/org.neo4j.kernel.extension.ExtensionFactory. This file is required for the DBMS to be able to service load the extension.
 * If present, the JAR is assumed to store complex state that will not be reloadable. Otherwise, the JAR is assumed to be "stateless", and we
 * thus take care to resolve it in the local classloader, rather than resolving it in the parent classloader as would happen if the archive is
 * on the classpath.
 */
class ProcedureClassLoader extends URLClassLoader {

    /**
     * Return a new ProcedureClassLoader from a collection of JARs
     *
     * @param jars Paths to JAR archives
     * @return the created classloader and a list of classes it has resolved.
     */
    public static Result setup(
            Collection<Path> jars, InternalLog log, boolean procedureReloadEnabled, ProcedureClassPreloading preload)
            throws ZipException, ProcedureException {
        return setup(ProcedureClassLoader.class.getClassLoader(), jars, log, procedureReloadEnabled, preload);
    }

    private static List<JarContent> reloadable(List<JarContent> all) {
        return all.stream().filter(JarContent::reloadable).toList();
    }

    @VisibleForTesting
    static Result setup(
            ClassLoader parent,
            Collection<Path> jars,
            InternalLog log,
            boolean procedureReloadEnabled,
            ProcedureClassPreloading preload)
            throws ZipException, ProcedureException {

        // Process classes to determine if a JAR is reloadable or not.
        // Memoize all class names of the reloadable JARs, and override classloader for these.
        var content = enumerateJarContent(jars, log, preload);

        // Add the classes to resolve on-demand locally in the ProcedureClassLoader
        var loader = new ProcedureClassLoader(
                jars.stream().map(ProcedureClassLoader::toURL).toArray(URL[]::new),
                parent,
                procedureReloadEnabled ? reloadable(content) : List.of());

        // Actively classload classes discovered procedures (or everything, if requested).
        var entries = resolveAll(content, log, loader::loadClass);

        return new Result(loader, entries);
    }

    public record Result(ProcedureClassLoader loader, List<Entry> loadedClasses) {}

    private final Set<String> localClasses = new HashSet<>();

    private ProcedureClassLoader(URL[] urls, ClassLoader parent, List<JarContent> reloadableJarContent) {
        super(urls, parent);
        for (var entry : reloadableJarContent) {
            localClasses.addAll(entry.classes());
        }
    }

    // Register the classloader as parallel capable to avoid deadlocks. We want to mimic the
    // behaviour of the URLClassLoader.
    static {
        ClassLoader.registerAsParallelCapable();
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (!localClasses.contains(name)) {
            // If the JAR/class was not determined to be reloadable, then defer to parent loader.
            return super.loadClass(name, resolve);
        }

        // Find the class directly among the JARs of this classloader.
        // If we can't find it for some reason, fail with a ClassNotFoundException.
        synchronized (getClassLoadingLock(name)) {
            // Load the class, if already resolved
            Class<?> klass = findLoadedClass(name);
            if (klass == null) {
                // Go look in the JARs
                klass = findClass(name);
            }

            if (resolve) {
                // Avoid re-resolving the class if requested.
                resolveClass(klass);
            }

            return klass;
        }
    }

    private interface ClassResolver {
        Class<?> resolve(String name) throws ClassNotFoundException;
    }

    public record Entry(Path jar, Class<?> cls) {}

    private static List<Entry> resolveAll(List<JarContent> enumeration, InternalLog log, ClassResolver resolver)
            throws ProcedureException {
        var entries = new ArrayList<Entry>();
        for (var jc : enumeration) {
            entries.addAll(resolve(jc.jar, jc.toLoadEagerly(), log, resolver));
        }
        return entries;
    }

    private static List<Entry> resolve(Path jar, Set<String> classes, InternalLog log, ClassResolver resolver)
            throws ProcedureException {

        List<Throwable> exceptions = new ArrayList<>();
        List<Entry> entries = new ArrayList<>();
        for (var className : classes) {

            Class<?> klass;
            try {
                klass = resolver.resolve(className);
            } catch (ClassNotFoundException exc) {
                // Should not happen...
                exceptions.add(exc);
                continue;
            } catch (IllegalAccessError exc) {
                // Will likely happen when a different versions of library already has been loaded by the DBMS
                logWarning(log, className, jar, exc);
                exceptions.add(exc);
                continue;
            } catch (NoClassDefFoundError exc) {
                // This error is considered non-fatal in the current implementation,
                // and is triggered e.g. by attempting to classload "META-INF.versions.9.my.package".
                logWarning(log, className, jar, exc);
                continue;
            } catch (LinkageError exc) {
                // Not quite sure what errors trigger this case.
                logWarning(log, className, jar, exc);
                continue;
            }

            // Evaluate the declared attributes of the class, to attempt to produce a LinkageError
            // if the dependency is unmet.
            try {
                //noinspection ResultOfMethodCallIgnored
                klass.getDeclaredClasses();
                //noinspection ResultOfMethodCallIgnored
                klass.getDeclaredMethods();
                //noinspection ResultOfMethodCallIgnored
                klass.getDeclaredFields();

                entries.add(new Entry(jar, klass));
            } catch (LinkageError | Exception exc) {
                logWarning(log, className, jar, exc);
            }
        }

        // Collect exceptions and throw them as a unit
        if (!exceptions.isEmpty()) {
            throw ProcedureException.surpressedRegisterFailed(exceptions);
        }

        return entries;
    }

    private static void logWarning(InternalLog log, String className, Path jar, Throwable exc) {
        log.warn(
                "Failed to load `%s` from plugin jar `%s`: %s: %s",
                className, jar, exc.getClass().getName(), exc.getMessage());
    }

    private static URL toURL(Path f) {
        try {
            return f.toUri().toURL();
        } catch (MalformedURLException e) {
            throw new RuntimeException(e);
        }
    }

    private static List<JarContent> enumerateJarContent(
            Collection<Path> jars, InternalLog log, ProcedureClassPreloading preload) throws ZipException {
        List<JarContent> out = new ArrayList<>();
        List<String> invalidFiles = new ArrayList<>();

        for (Path pth : jars) {
            try (var jf = open(pth)) {
                var content = listContent(pth, jf, preload);
                out.add(content);
            } catch (IOException exc) {
                log.error(String.format("Plugin jar file: %s corrupted.", pth));
                invalidFiles.add(pth.getFileName().toString());
            }
        }

        if (!invalidFiles.isEmpty()) {
            throw new ZipException(String.format(
                    "Some jar procedure files (%s) are invalid, see log for details.",
                    String.join(", ", invalidFiles)));
        }

        return out;
    }

    private record JarContent(Path jar, Set<String> classes, Set<String> toLoadEagerly, boolean reloadable) {}

    private static JarContent listContent(Path jar, JarFile jf, ProcedureClassPreloading preload) {
        final ASMAnnotationScanner procedureScanner = new ASMAnnotationScanner(Set.of(
                Procedure.class,
                UserFunction.class,
                UserAggregationFunction.class,
                UserAggregationUpdate.class,
                UserAggregationResult.class));

        Set<String> classes = new HashSet<>();
        Set<String> toLoadEagerly = new HashSet<>();
        var it = jf.versionedStream().iterator();
        // Process all entries in the JAR
        while (it.hasNext()) {
            var entry = it.next();
            var name = entry.getName();

            // If classfile, find all constituents for the localized classloader, and which classes to eagerly load.
            if (entry.getName().endsWith(".class")) {
                var qn = qualifiedName(name);

                classes.add(qn);
                if (preload == ProcedureClassPreloading.ALL
                        || procedureScanner.checkIfClassContainsAnnotation(jf, entry)) {
                    toLoadEagerly.add(qn);
                }
            } else if (false) {
                // HANDLE RESOURCES
            }
        }

        // A JAR must have a service loading record, for extensions to be loaded.
        boolean hasExtension = jf.getEntry("META-INF/services/" + ExtensionFactory.class.getCanonicalName()) != null;
        boolean reloadable = !hasExtension;

        return new JarContent(
                jar, Collections.unmodifiableSet(classes), Collections.unmodifiableSet(toLoadEagerly), reloadable);
    }

    private static String qualifiedName(String name) {
        return name.substring(0, name.length() - ".class".length()).replace('/', '.');
    }

    private static JarFile open(Path pth) throws IOException {
        Objects.requireNonNull(pth);

        return new JarFile(pth.toFile(), true, ZipFile.OPEN_READ, JarFile.runtimeVersion());
    }
}
