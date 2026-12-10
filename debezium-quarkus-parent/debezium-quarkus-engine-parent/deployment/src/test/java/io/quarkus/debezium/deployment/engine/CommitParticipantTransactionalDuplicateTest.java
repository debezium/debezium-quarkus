/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.quarkus.debezium.deployment.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.engine.DebeziumEngine.TransactionalCommitParticipant;
import io.quarkus.test.QuarkusUnitTest;

/**
 * An engine accepts at most one transactional commit participant, so two of them for the default engine must fail the build.
 */
public class CommitParticipantTransactionalDuplicateTest {

    @RegisterExtension
    static final QuarkusUnitTest setup = new QuarkusUnitTest()
            .withApplicationRoot((jar) -> jar.addClasses(Transactional.class, FirstTransactionalParticipant.class, SecondTransactionalParticipant.class))
            .overrideConfigKey("quarkus.debezium.engine.autostart", "false")
            .overrideConfigKey("quarkus.debezium.name", "commit")
            .overrideConfigKey("quarkus.debezium.topic.prefix", "commit")
            .overrideConfigKey("quarkus.debezium.offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore")
            .assertException(t -> assertThat(t)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Found 2 transactional commit participants for the engine 'default' but only one is allowed")
                    .hasMessageContaining("FirstTransactionalParticipant")
                    .hasMessageContaining("SecondTransactionalParticipant"));

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should fail the build when two transactional commit participants belong to the default engine")
    void shouldFailBuild() {
    }

    abstract static class Transactional implements TransactionalCommitParticipant<Object> {
        @Override
        public Class<Object> transactionType() {
            return Object.class;
        }

        @Override
        public Object transaction(long commitId) {
            return new Object();
        }

        @Override
        public void commit(long commitId) {
        }

        @Override
        public Optional<Map<String, ?>> prepare(long commitId) {
            return Optional.empty();
        }

        @Override
        public void committed(CommittedOffsets committed) {
        }

        @Override
        public void aborted(long commitId, Throwable cause) {
        }

        @Override
        public void restored(Map<String, ?> sourcePartition, Map<String, ?> checkpoint) {
        }
    }

    @ApplicationScoped
    public static class FirstTransactionalParticipant extends Transactional {
        @Override
        public String name() {
            return "first";
        }
    }

    @ApplicationScoped
    public static class SecondTransactionalParticipant extends Transactional {
        @Override
        public String name() {
            return "second";
        }
    }
}
