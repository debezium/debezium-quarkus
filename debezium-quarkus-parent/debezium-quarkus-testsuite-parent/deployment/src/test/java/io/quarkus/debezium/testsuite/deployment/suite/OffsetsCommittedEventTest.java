/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.quarkus.debezium.testsuite.deployment.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.given;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.events.Engine;
import io.debezium.runtime.events.OffsetsCommittedEvent;
import io.quarkus.debezium.testsuite.deployment.SuiteTags;
import io.quarkus.debezium.testsuite.deployment.TestSuiteConfigurations;
import io.quarkus.test.QuarkusUnitTest;

/**
 * The offsets are stored in a file and flushed on every batch (flush interval 0), so that the observer can check that the
 * offsets are stored when the event is fired. The path is fixed because the test class is loaded again by the Quarkus
 * classloader.
 */
@Tag(SuiteTags.DEFAULT)
public class OffsetsCommittedEventTest {

    private static final Path OFFSETS = offsetsFile();

    @Inject
    OffsetsCommittedHandler handler;

    @RegisterExtension
    static final QuarkusUnitTest setup = new QuarkusUnitTest()
            .withApplicationRoot((jar) -> jar.addClasses(OffsetsCommittedHandler.class))
            .withConfigurationResource("debezium-quarkus-testsuite.properties")
            .overrideConfigKey("quarkus.debezium.offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore")
            .overrideConfigKey("quarkus.debezium.offset.storage.file.filename", OFFSETS.toString())
            .overrideConfigKey("quarkus.debezium.offset.flush.interval.ms", "0");

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should fire the event after the offsets are stored")
    void shouldFireTheEventAfterTheOffsetsAreStored() {
        given().await()
                .atMost(TestSuiteConfigurations.TIMEOUT, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(handler.offsetsStoredWhenFired()).isNotEmpty());

        assertThat(handler.offsetsStoredWhenFired()).containsOnly(true);
    }

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should fire the event for the engine that committed the offsets")
    void shouldFireTheEventForTheEngineThatCommitted() {
        given().await()
                .atMost(TestSuiteConfigurations.TIMEOUT, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(handler.engines()).isNotEmpty());

        assertThat(handler.engines()).containsOnly("default");
    }

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should tell the offsets that each commit stored")
    void shouldTellTheOffsetsThatEachCommitStored() {
        given().await()
                .atMost(TestSuiteConfigurations.TIMEOUT, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(handler.commits()).isNotEmpty());

        assertThat(handler.commits()).allSatisfy(commit -> assertThat(commit.offsets()).isNotEmpty());
        assertThat(handler.commits()).extracting(CommittedOffsets::id).isSorted().doesNotHaveDuplicates();
    }

    private static Path offsetsFile() {
        Path file = Path.of("target", "debezium-offsets-committed", "offsets.dat");
        try {
            Files.createDirectories(file.getParent());
            Files.deleteIfExists(file);
            return file;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @ApplicationScoped
    static class OffsetsCommittedHandler {
        private final List<Boolean> offsetsStoredWhenFired = new CopyOnWriteArrayList<>();
        private final List<String> engines = new CopyOnWriteArrayList<>();
        private final List<CommittedOffsets> commits = new CopyOnWriteArrayList<>();

        public void committed(@Observes OffsetsCommittedEvent event) throws IOException {
            offsetsStoredWhenFired.add(Files.exists(OFFSETS) && Files.size(OFFSETS) > 0);
            commits.add(event.getCommittedOffsets());
        }

        public void committedByDefault(@Observes @Engine("default") OffsetsCommittedEvent event) {
            engines.add(event.getEngine().manifest().id());
        }

        public List<Boolean> offsetsStoredWhenFired() {
            return offsetsStoredWhenFired;
        }

        public List<String> engines() {
            return engines;
        }

        public List<CommittedOffsets> commits() {
            return commits;
        }
    }
}
