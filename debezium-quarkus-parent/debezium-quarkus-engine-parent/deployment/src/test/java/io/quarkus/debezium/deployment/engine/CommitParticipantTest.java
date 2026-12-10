/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.quarkus.debezium.deployment.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommitParticipant;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.Capturing;
import io.debezium.runtime.CapturingEvent;
import io.debezium.runtime.events.Engine;
import io.quarkus.test.QuarkusUnitTest;

/**
 * The commit participant beans of the default engine are registered with the engine, ordered by name, and told each commit.
 * A bean qualified for an engine that the application doesn't run is never used.
 * <p>
 * A fake connector produces one record per poll, so the engine commits after every batch and there is no database to start.
 */
public class CommitParticipantTest {

    @Inject
    CommitLog log;

    @RegisterExtension
    static final QuarkusUnitTest setup = new QuarkusUnitTest()
            .withApplicationRoot((jar) -> jar.addClasses(CommitLog.class, RecordingParticipant.class,
                    OmegaParticipant.class, AlphaParticipant.class, BetaParticipant.class, OtherEngineParticipant.class,
                    CaptureHandler.class, FakeConnector.class, FakeTask.class))
            .overrideConfigKey("quarkus.debezium.name", "commit")
            .overrideConfigKey("quarkus.debezium.topic.prefix", "commit")
            .overrideConfigKey("quarkus.debezium.connector.class", FakeConnector.class.getName())
            .overrideConfigKey("quarkus.debezium.offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore")
            .overrideConfigKey("quarkus.debezium.offset.flush.interval.ms", "0");

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should prepare the participants of the default engine in the order of their names, and tell them the committed offsets")
    void shouldPrepareAndCommitTheParticipantsOfTheDefaultEngine() throws InterruptedException {
        List<String> events = awaitCommitOf("alpha-sink");

        assertThat(events.stream().filter(event -> event.startsWith("prepare:")).limit(3))
                .containsExactly("prepare:alpha-sink", "prepare:beta-sink", "prepare:omega-sink");
        assertThat(events).anyMatch(event -> event.startsWith("committed:alpha-sink:") && !event.endsWith(":0"));
        assertThat(events).anyMatch(event -> event.startsWith("committed:omega-sink:") && !event.endsWith(":0"));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    @DisplayName("should not prepare or commit the participant qualified for an engine that the application does not run")
    void shouldNotUseTheParticipantOfAnotherEngine() throws InterruptedException {
        List<String> events = awaitCommitOf("alpha-sink");

        assertThat(events).noneMatch(event -> event.contains("other-sink"));
    }

    /**
     * Waits until the participant is told a commit, and returns the events logged until then.
     */
    private List<String> awaitCommitOf(String participant) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            List<String> events = log.events();
            if (events.stream().anyMatch(event -> event.startsWith("committed:" + participant + ":"))) {
                return events;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("the participant " + participant + " was never told a commit, events: " + log.events());
    }

    @ApplicationScoped
    public static class CommitLog {
        private final List<String> events = new CopyOnWriteArrayList<>();

        void add(String event) {
            events.add(event);
        }

        List<String> events() {
            return List.copyOf(events);
        }
    }

    /**
     * Logs the calls of the engine as {@code prepare:<name>} and {@code committed:<name>:<number of source partitions>}.
     */
    public abstract static class RecordingParticipant implements CommitParticipant {
        @Inject
        CommitLog log;

        @Override
        public Optional<Map<String, ?>> prepare(long commitId) {
            log.add("prepare:" + name());
            return Optional.empty();
        }

        @Override
        public void committed(CommittedOffsets committed) {
            log.add("committed:" + name() + ":" + committed.offsets().size());
        }

        @Override
        public void aborted(long commitId, Throwable cause) {
            log.add("aborted:" + name());
        }

        @Override
        public void restored(Map<String, ?> sourcePartition, Map<String, ?> checkpoint) {
        }
    }

    /**
     * Unqualified, so it belongs to the default engine. Its name sorts last, although it is declared first, to show
     * that the engine orders the participants by name.
     */
    @ApplicationScoped
    public static class OmegaParticipant extends RecordingParticipant {
        @Override
        public String name() {
            return "omega-sink";
        }
    }

    /**
     * Unqualified, so it belongs to the default engine.
     */
    @ApplicationScoped
    public static class AlphaParticipant extends RecordingParticipant {
        @Override
        public String name() {
            return "alpha-sink";
        }
    }

    /**
     * Qualified with the id of the default engine, so it belongs to the default engine too.
     */
    @ApplicationScoped
    @Engine("default")
    public static class BetaParticipant extends RecordingParticipant {
        @Override
        public String name() {
            return "beta-sink";
        }
    }

    /**
     * Qualified for an engine that the application does not configure, so the engine never gets it.
     */
    @ApplicationScoped
    @Engine("other")
    public static class OtherEngineParticipant extends RecordingParticipant {
        @Override
        public String name() {
            return "other-sink";
        }
    }

    @ApplicationScoped
    public static class CaptureHandler {
        @Capturing
        public void capture(CapturingEvent<SourceRecord, SourceRecord> event) {
        }
    }

    public static class FakeConnector extends SourceConnector {
        @Override
        public String version() {
            return "test";
        }

        @Override
        public void start(Map<String, String> props) {
        }

        @Override
        public Class<? extends Task> taskClass() {
            return FakeTask.class;
        }

        @Override
        public List<Map<String, String>> taskConfigs(int maxTasks) {
            return List.of(Map.of());
        }

        @Override
        public void stop() {
        }

        @Override
        public ConfigDef config() {
            return new ConfigDef();
        }
    }

    public static class FakeTask extends SourceTask {
        private static final Schema VALUE = SchemaBuilder.struct().name("fake.Value").field("position", Schema.INT64_SCHEMA).build();

        private long position;

        @Override
        public String version() {
            return "test";
        }

        @Override
        public void start(Map<String, String> props) {
        }

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            Thread.sleep(20);
            position++;
            return List.of(new SourceRecord(Map.of("server", "commit"), Map.of("position", position), "commit.topic",
                    VALUE, new Struct(VALUE).put("position", position)));
        }

        @Override
        public void stop() {
        }
    }
}
