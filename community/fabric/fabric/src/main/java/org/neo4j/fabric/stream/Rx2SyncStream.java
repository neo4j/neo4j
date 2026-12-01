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
package org.neo4j.fabric.stream;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import org.neo4j.fabric.executor.Exceptions;
import org.neo4j.kernel.api.exceptions.Status;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.publisher.Flux;

public class Rx2SyncStream {
    private static final RecordOrError END = new RecordOrError(null, null);
    private final RecordSubscriber recordSubscriber;
    private final BlockingQueue<RecordOrError> buffer;
    private final int batchSize;
    // Number of requested records that have not been consumed by the reader yet.
    // Only accessed by the reader, so no synchronization is needed. The decision to request a new batch deliberately
    // does not depend on what the producer has delivered so far, because the producer runs concurrently with the
    // reader.
    private int outstanding;

    public Rx2SyncStream(Flux<Record> records, int batchSize) {
        this.batchSize = batchSize;
        // A new batch is only requested when every record of the previous batch has been consumed by the reader
        // (see outstanding), so the buffer is empty at that point and at most batchSize records can be added to it.
        // The +1 is because a record denoting an error or the end of the stream is also added to the buffer
        // (they are mutually exclusive, so +1 is enough).
        buffer = new ArrayBlockingQueue<>(batchSize + 1);
        this.recordSubscriber = new RecordSubscriber();
        records.subscribeWith(recordSubscriber);
    }

    public Record readRecord() {
        maybeRequest();

        RecordOrError recordOrError;
        try {
            recordOrError = buffer.take();
        } catch (InterruptedException e) {
            recordSubscriber.close();
            throw new IllegalStateException(e);
        }
        if (recordOrError == END) {
            return null;
        }

        if (recordOrError.error != null) {
            throw Exceptions.transformUnexpectedError(Status.Statement.ExecutionFailed, recordOrError.error);
        }

        outstanding--;
        return recordOrError.record;
    }

    public boolean completed() {
        return buffer.peek() == END;
    }

    public void close() {
        recordSubscriber.close();
    }

    private void maybeRequest() {
        if (outstanding == 0) {
            outstanding = batchSize;
            recordSubscriber.request(batchSize);
        }
    }

    private class RecordSubscriber implements Subscriber<Record> {

        private volatile Subscription subscription;

        @Override
        public void onSubscribe(Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(Record record) {
            buffer.add(new RecordOrError(record, null));
        }

        @Override
        public void onError(Throwable throwable) {
            buffer.add(new RecordOrError(null, throwable));
        }

        @Override
        public void onComplete() {
            buffer.add(END);
        }

        void request(long numberOfRecords) {
            subscription.request(numberOfRecords);
        }

        void close() {
            subscription.cancel();
        }
    }

    private record RecordOrError(Record record, Throwable error) {}
}
