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
package org.neo4j.storageengine.api.txstate;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class TxStateVisitorClassInitializationTest {
    private static final int ATTEMPTS = 2_000;
    private static final long JOIN_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(10);

    @Test
    void concurrentInitializationOfInterfaceAndAdapterMustNotDeadlock() throws Exception {
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            var loader = new IsolatingClassLoader(TxStateVisitorClassInitializationTest.class.getClassLoader());
            var barrier = new CyclicBarrier(2);
            var failure = new AtomicReference<Throwable>();
            var interfaceInit = initializer(loader, TxStateVisitor.class.getName(), barrier, failure);
            var adapterInit = initializer(loader, TxStateVisitor.Adapter.class.getName(), barrier, failure);

            interfaceInit.start();
            adapterInit.start();
            interfaceInit.join(JOIN_TIMEOUT_MILLIS);
            adapterInit.join(JOIN_TIMEOUT_MILLIS);

            assertThat(interfaceInit.isAlive() || adapterInit.isAlive())
                    .as("class initialization deadlock on attempt %d", attempt)
                    .isFalse();
            assertThat(failure.get()).isNull();
        }
    }

    private static Thread initializer(
            ClassLoader loader, String className, CyclicBarrier barrier, AtomicReference<Throwable> failure) {
        var thread = new Thread(() -> {
            try {
                barrier.await();
                Class.forName(className, true, loader);
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        thread.setDaemon(true);
        return thread;
    }

    private static final class IsolatingClassLoader extends ClassLoader {
        private static final String ISOLATED_PREFIX = TxStateVisitor.class.getName();

        IsolatingClassLoader(ClassLoader parent) {
            super(parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith(ISOLATED_PREFIX)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                var loaded = findLoadedClass(name);
                if (loaded == null) {
                    loaded = defineIsolated(name);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        private Class<?> defineIsolated(String name) throws ClassNotFoundException {
            var resource = name.replace('.', '/') + ".class";
            try (InputStream in = getParent().getResourceAsStream(resource)) {
                if (in == null) {
                    throw new ClassNotFoundException(name);
                }
                var bytes = in.readAllBytes();
                return defineClass(name, bytes, 0, bytes.length);
            } catch (IOException e) {
                throw new ClassNotFoundException(name, e);
            }
        }
    }
}
