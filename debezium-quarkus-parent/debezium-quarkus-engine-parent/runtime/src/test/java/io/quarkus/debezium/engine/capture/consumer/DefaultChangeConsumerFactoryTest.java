/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.quarkus.debezium.engine.capture.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.Capturing;
import io.debezium.runtime.CapturingEvents;
import io.debezium.runtime.EngineManifest;
import io.quarkus.debezium.engine.capture.CapturingInvoker;

class DefaultChangeConsumerFactoryTest {

    private final List<BatchEvent> captured = new ArrayList<>();

    @Test
    @FixFor("debezium/dbz#3277")
    @DisplayName("should tell the position of each event in the batch")
    void shouldTellThePositionOfEachEventInTheBatch() throws InterruptedException {
        final DefaultChangeConsumerFactory factory = new DefaultChangeConsumerFactory(null, events -> new AllDestinations(),
                Optional.empty());

        factory.get(new EngineManifest("default")).handleBatch(
                List.of(new Event("1|{server=inventory}|pg1:lsn=100;n=1"), new Event(null)),
                new Committer());

        assertThat(captured).extracting(BatchEvent::eventPosition)
                .containsExactly(Optional.of("1|{server=inventory}|pg1:lsn=100;n=1"), Optional.empty());
    }

    /**
     * Captures the events of every destination, like a method annotated with {@code @Capturing} without a destination.
     */
    private final class AllDestinations implements CapturingInvoker<CapturingEvents> {

        @Override
        public String destination() {
            return Capturing.ALL;
        }

        @Override
        @SuppressWarnings("unchecked")
        public void capture(CapturingEvents events) {
            captured.addAll(events.records());
        }

        @Override
        public String engine() {
            return "default";
        }
    }

    /**
     * A change event whose connector told the given position, or none.
     */
    private record Event(String position) implements ChangeEvent<Object, Object> {

        @Override
        public Object key() {
            return null;
        }

        @Override
        public Object value() {
            return null;
        }

        @Override
        public String destination() {
            return "inventory.customers";
        }

        @Override
        public Integer partition() {
            return null;
        }

        @Override
        public Optional<String> eventPosition() {
            return Optional.ofNullable(position);
        }
    }

    private static final class Committer implements DebeziumEngine.RecordCommitter<ChangeEvent<Object, Object>> {

        @Override
        public void markProcessed(ChangeEvent<Object, Object> record) {
        }

        @Override
        public void markBatchFinished() {
        }

        @Override
        public void markProcessed(ChangeEvent<Object, Object> record, DebeziumEngine.Offsets sourceOffsets) {
        }

        @Override
        public DebeziumEngine.Offsets buildOffsets() {
            return null;
        }
    }
}
