/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.runtime.events;

import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.Debezium;

/**
 * This event is fired after the engine stored offsets, and tells which ones: {@link #getCommittedOffsets()} has, for each
 * source partition, the offset the commit stored. It is fired synchronously, on the thread that committed the offsets:
 * after a batch, before that thread processes another one, and on the final commit when the engine stops. It is not
 * fired when there was nothing to commit or the commit failed.
 * <p>
 * The tasks of an engine share the offsets to commit, so a commit after a batch of one task can also store the offsets
 * of the records that other tasks processed. The events are fired in the order of the commits, and the engine does not
 * start the next commit until the observers have returned, so observers should be short.
 * <p>
 * It is not a lifecycle event: depending on {@code offset.flush.interval.ms}, it can be fired after every batch.
 * An exception thrown by an observer is logged by the engine and does not fail the commit, since the offsets are
 * already stored.
 */
public final class OffsetsCommittedEvent {

    private final Debezium engine;
    private final CommittedOffsets committedOffsets;

    public OffsetsCommittedEvent(Debezium engine, CommittedOffsets committedOffsets) {
        this.engine = engine;
        this.committedOffsets = committedOffsets;
    }

    public Debezium getEngine() {
        return engine;
    }

    /**
     * @return the number of the commit and, for each source partition, the offset it stored
     */
    public CommittedOffsets getCommittedOffsets() {
        return committedOffsets;
    }
}
