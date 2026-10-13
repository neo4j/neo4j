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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.configuration.GraphDatabaseInternalSettings.ProcedureClassPreloading;
import org.neo4j.internal.kernel.api.exceptions.ProcedureException;
import org.neo4j.logging.NullLog;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.jar.JarBuilder;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class ProcedureClassLoaderTest {

    @Inject
    TestDirectory testDirectory;

    Path archive;

    @BeforeEach
    void createExtension() throws IOException {
        archive = testDirectory.file("extension.jar");
    }

    @ParameterizedTest(name = "procedureReloadEnabled {0}, withExtension {1}, preload {2}")
    @CsvSource({
        "true, true, ALL",
        "true, false, ALL",
        "false, true, ALL",
        "false, false, ALL",
        "true, true, ANNOTATED",
        "true, false, ANNOTATED",
        "false, true, ANNOTATED",
        "false, false, ANNOTATED"
    })
    void whenJarIsOnClasspath(boolean procedureReloadEnabled, boolean withExtension, ProcedureClassPreloading preload)
            throws IOException, ProcedureException {
        // Given a JAR with an extension on the classpath
        var appClassloader = makeClassloaderWithClasspath(archive);

        if (withExtension) {
            CustomExtensionUtils.createProcedureWithExtensionJar(archive);
        } else {
            CustomExtensionUtils.createProcedureJar(archive);
        }

        // when
        var result = ProcedureClassLoader.setup(
                appClassloader, List.of(archive), NullLog.getInstance(), procedureReloadEnabled, preload);

        // If the feature is enabled, and the JAR does not contain extensions, then  we want the classloader
        // to be the ProcedureClassLoader that makes procedures reloadable. In other cases, we expect that
        // the application classloader takes over.
        ClassLoader expectedClassLoader;
        if (procedureReloadEnabled && !withExtension) {
            expectedClassLoader = result.loader();
        } else {
            expectedClassLoader = appClassloader;
        }
        assertClassloader(result.loadedClasses(), expectedClassLoader);
    }

    @ParameterizedTest(name = "withExtension {0}")
    @CsvSource({"false, ALL", "true, ALL", "false, ANNOTATED", "true, ANNOTATED"})
    void whenJarIsNotOnClasspath(boolean withExtension, ProcedureClassPreloading preload)
            throws IOException, ProcedureException {
        // Given a JAR with an empty classpath
        var appClassloader = makeClassloaderWithClasspath();

        if (withExtension) {
            CustomExtensionUtils.createProcedureWithExtensionJar(archive);
        } else {
            CustomExtensionUtils.createProcedureJar(archive);
        }

        // when
        var result = ProcedureClassLoader.setup(
                appClassloader,
                List.of(archive),
                NullLog.getInstance(),
                true, // This can only occur with reloadProceduresFromDisk = true,
                preload);

        // then we expect that all classes use the procedure classloader
        assertClassloader(result.loadedClasses(), result.loader());
    }

    @ParameterizedTest
    @EnumSource()
    void validateClassloaderUsesParallelCapableFromURL(ProcedureClassPreloading preload)
            throws ZipException, ProcedureException {
        var result = ProcedureClassLoader.setup(List.of(), NullLog.getInstance(), true, preload);

        // We want our classloader to look and feel like an URLClassLoader
        var loader = new URLClassLoader(new URL[] {});
        assertThat(result.loader().isRegisteredAsParallelCapable()).isEqualTo(loader.isRegisteredAsParallelCapable());
    }

    @ParameterizedTest(name = "preload {0}, alreadyLoadedByParent {1}")
    @CsvSource({"ALL, false", "ALL, true", "ANNOTATED, false", "ANNOTATED, true"})
    void loadsCircularDependencyWhenJarOnClasspath(ProcedureClassPreloading preload, boolean alreadyLoadedByParent)
            throws Exception {

        // Given a JAR on the app classpath, containing a class and a nested class that refer to each other
        var appClassloader = makeClassloaderWithClasspath(archive);
        createJarWithClasses(archive, ClassWithDependentInnerClass.class, ClassWithDependentInnerClass.Result.class);
        if (alreadyLoadedByParent) {
            appClassloader.loadClass(ClassWithDependentInnerClass.class.getName());
            appClassloader.loadClass(ClassWithDependentInnerClass.Result.class.getName());
        }

        // When
        var result = ProcedureClassLoader.setup(appClassloader, List.of(archive), NullLog.getInstance(), true, preload);

        // Then
        int numLoadedClasses = preload == ProcedureClassPreloading.ALL ? 2 : 1;
        assertThat(result.loadedClasses()).hasSize(numLoadedClasses);
        assertClassloader(result.loadedClasses(), result.loader());

        // Select the procedure class, construct it, and invoke the method
        var procedureClass = result.loader().loadClass(ClassWithDependentInnerClass.class.getName());
        assertThat(procedureClass.getClassLoader()).isSameAs(result.loader());

        var procedureInstance = procedureClass.getConstructor().newInstance();

        var outputInstance = ((Stream<?>) procedureClass.getMethod("output").invoke(procedureInstance))
                .findFirst()
                .orElseThrow();
        var outputClass = outputInstance.getClass();

        // In addition, when we invoke the loaded procedure, then the right classloader should be used
        assertThat(outputClass.getName()).isEqualTo(ClassWithDependentInnerClass.Result.class.getName());
        assertThat(outputClass.getClassLoader()).isSameAs(result.loader());
    }

    @ParameterizedTest()
    @EnumSource(ProcedureClassPreloading.class)
    void loadsCircularDependencyWhenJarNotOnClasspath(ProcedureClassPreloading preload) throws Exception {

        // Given a JAR on the app classpath, containing a class and a nested class that refer to each other
        var appClassloader = makeClassloaderWithClasspath();
        createJarWithClasses(archive, ClassWithDependentInnerClass.class, ClassWithDependentInnerClass.Result.class);

        // When
        var result = ProcedureClassLoader.setup(appClassloader, List.of(archive), NullLog.getInstance(), true, preload);

        // Then
        int numLoadedClasses = preload == ProcedureClassPreloading.ALL ? 2 : 1;
        assertThat(result.loadedClasses()).hasSize(numLoadedClasses);
        assertClassloader(result.loadedClasses(), result.loader());

        // Select the procedure class, construct it, and invoke the method
        var procedureClass = result.loader().loadClass(ClassWithDependentInnerClass.class.getName());
        assertThat(procedureClass.getClassLoader()).isSameAs(result.loader());

        var procedureInstance = procedureClass.getConstructor().newInstance();

        var outputInstance = ((Stream<?>) procedureClass.getMethod("output").invoke(procedureInstance))
                .findFirst()
                .orElseThrow();
        var outputClass = outputInstance.getClass();

        // In addition, when we invoke the loaded procedure, then the right classloader should be used
        assertThat(outputClass.getName()).isEqualTo(ClassWithDependentInnerClass.Result.class.getName());
        assertThat(outputClass.getClassLoader()).isSameAs(result.loader());
    }

    @ParameterizedTest()
    @EnumSource(ProcedureClassPreloading.class)
    void shouldResolveSupertypesInSameLoaderWhenJarIsOnClasspath(ProcedureClassPreloading preload) throws Exception {
        // Given a JAR on the app classpath, containing a class together with its superclass and interface.
        // The subclass is listed first so that defining it forces the supertypes to be resolved.
        var appClassloader = makeClassloaderWithClasspath(archive);
        createJarWithClasses(archive, ClassWithSupertypesInJar.class, SuperTypeInJar.class, InterfaceInJar.class);

        // when
        var result = ProcedureClassLoader.setup(appClassloader, List.of(archive), NullLog.getInstance(), true, preload);

        // then the whole hierarchy should be defined by the procedure classloader
        assertClassloader(result.loadedClasses(), result.loader());
        var klass = result.loader().loadClass(ClassWithSupertypesInJar.class.getName());
        assertThat(klass.getClassLoader()).isSameAs(result.loader());
        assertThat(klass.getSuperclass().getClassLoader()).isSameAs(result.loader());
        assertThat(klass.getSuperclass().getName()).isEqualTo(SuperTypeInJar.class.getName());
        assertThat(klass.getSuperclass().getInterfaces()).hasOnlyOneElementSatisfying(iface -> {
            assertThat(iface.getName()).isEqualTo(InterfaceInJar.class.getName());
            assertThat(iface.getClassLoader()).isSameAs(result.loader());
        });
        assertThat(klass.getMethod("greeting").invoke(klass.getConstructor().newInstance()))
                .isEqualTo("hello");
    }

    @ParameterizedTest()
    @EnumSource(ProcedureClassPreloading.class)
    void shouldResolveSupertypesInSameLoaderWhenJarIsNotOnClasspath(ProcedureClassPreloading preload) throws Exception {
        // Given a JAR on the app classpath, containing a class together with its superclass and interface.
        // The subclass is listed first so that defining it forces the supertypes to be resolved.
        var appClassloader = makeClassloaderWithClasspath();
        createJarWithClasses(archive, ClassWithSupertypesInJar.class, SuperTypeInJar.class, InterfaceInJar.class);

        // when
        var result = ProcedureClassLoader.setup(appClassloader, List.of(archive), NullLog.getInstance(), true, preload);

        // then the whole hierarchy should be defined by the procedure classloader
        assertClassloader(result.loadedClasses(), result.loader());
        var klass = result.loader().loadClass(ClassWithSupertypesInJar.class.getName());
        assertThat(klass.getClassLoader()).isSameAs(result.loader());
        assertThat(klass.getSuperclass().getClassLoader()).isSameAs(result.loader());
        assertThat(klass.getSuperclass().getName()).isEqualTo(SuperTypeInJar.class.getName());
        assertThat(klass.getSuperclass().getInterfaces()).hasOnlyOneElementSatisfying(iface -> {
            assertThat(iface.getName()).isEqualTo(InterfaceInJar.class.getName());
            assertThat(iface.getClassLoader()).isSameAs(result.loader());
        });
        assertThat(klass.getMethod("greeting").invoke(klass.getConstructor().newInstance()))
                .isEqualTo("hello");
    }

    private static void createJarWithClasses(Path path, Class<?>... classes) throws IOException {
        try (var out = new JarOutputStream(Files.newOutputStream(path))) {
            for (var cls : classes) {
                var entry = cls.getName().replace('.', '/') + ".class";
                out.putNextEntry(new ZipEntry(entry));
                out.write(JarBuilder.classCompiledBytes(entry));
                out.closeEntry();
            }
        }
    }

    private static ClassLoader makeClassloaderWithClasspath(Path... archives) {
        var urls = Arrays.stream(archives)
                .map(ProcedureClassLoaderTest::uncheckedToURL)
                .toArray(URL[]::new);
        return new URLClassLoader("FakeAppClassloader", urls, null);
    }

    private static URL uncheckedToURL(Path pth) {
        try {
            return pth.toUri().toURL();
        } catch (MalformedURLException exc) {
            throw new RuntimeException(exc);
        }
    }

    private void assertClassloader(List<ProcedureClassLoader.Entry> classes, ClassLoader expectedClassloader) {
        // Compare in string domain to make life easier w.r.t. difference message
        var actual = classes.stream()
                .map(entry -> entry.cls().getCanonicalName() + "->"
                        + entry.cls().getClassLoader().toString())
                .toList();
        var expected = classes.stream()
                .map(entry -> entry.cls().getCanonicalName() + "->" + expectedClassloader.toString())
                .toList();

        assertThat(actual).isEqualTo(expected);
    }
}
