/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.runtime;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.common.annotation.Incubating;
import io.debezium.engine.Header;

@Incubating
public interface BatchEvent {

    Object key();

    Object value();

    Integer partition();

    SourceRecord record();

    String destination();

    void commit();

    default <H> List<Header<H>> headers() {
        return Collections.emptyList();
    }

    /**
     * Tells the position of the event in the source, which stays the same when the connector sends the event again after a
     * restart, so a consumer that writes the events to a system of its own can recognize an event it already wrote. See
     * {@link io.debezium.engine.ChangeEvent#eventPosition()}.
     *
     * @return the position, or empty when there is none: for snapshot reads, for connectors that do not tell positions, and
     *         unless {@code event.position.enabled} is set
     */
    default Optional<String> eventPosition() {
        return Optional.empty();
    }
}
