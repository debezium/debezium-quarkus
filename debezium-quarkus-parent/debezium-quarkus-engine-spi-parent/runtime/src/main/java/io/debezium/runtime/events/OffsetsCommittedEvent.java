/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.runtime.events;

import io.debezium.runtime.Debezium;

/**
 * This event is fired after the engine stored the offsets of the records that were marked as processed. It is fired
 * synchronously, on the thread that committed the offsets: after a batch, before that thread processes another one,
 * and on the final commit when the engine stops. It is not fired when there was nothing to commit or the commit failed.
 * <p>
 * It is not a lifecycle event: depending on {@code offset.flush.interval.ms}, it can be fired after every batch.
 * An exception thrown by an observer is logged by the engine and does not fail the commit, since the offsets are
 * already stored.
 */
public final class OffsetsCommittedEvent {

    private final Debezium engine;

    public OffsetsCommittedEvent(Debezium engine) {
        this.engine = engine;
    }

    public Debezium getEngine() {
        return engine;
    }
}
