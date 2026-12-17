/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.quarkus.debezium.engine;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

import jakarta.enterprise.context.ApplicationScoped;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.embedded.Connect;
import io.debezium.embedded.async.ConvertingAsyncEngineBuilderFactory;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.DebeziumEngine.ChangeConsumer;
import io.debezium.engine.DebeziumEngine.CommitParticipant;
import io.debezium.engine.DebeziumEngine.Signaler;
import io.debezium.runtime.Connector;
import io.debezium.runtime.DebeziumStatus;
import io.debezium.runtime.EngineManifest;
import io.quarkus.debezium.engine.capture.consumer.SourceRecordEventConsumer;
import io.quarkus.debezium.engine.shutdown.ShutdownInvoker;
import io.quarkus.debezium.engine.shutdown.ShutdownInvokers;

@ApplicationScoped
class SourceRecordDebezium extends RunnableDebezium {

    private static final Logger LOGGER = LoggerFactory.getLogger(SourceRecordDebezium.class.getName());
    private final Map<String, String> configuration;
    private final Supplier<DebeziumEngine<?>> engineInstance;
    private DebeziumEngine<?> engine;
    private final Connector connector;
    private final StateHandler stateHandler;
    private final EngineManifest engineManifest;

    SourceRecordDebezium(Map<String, String> configuration,
                         StateHandler stateHandler,
                         Connector connector,
                         SourceRecordEventConsumer consumer,
                         EngineManifest engineManifest,
                         List<ShutdownInvoker> shutdown,
                         List<CommitParticipant> participants) {
        this.configuration = configuration;
        this.stateHandler = stateHandler;
        this.engineInstance = () -> {
            LOGGER.trace("Creating SourceRecordDebezium for engine {}", engineManifest);
            return ShutdownInvokers
                    .apply(CommitParticipants
                            .using(DebeziumEngine.create(Connect.class, Connect.class, Connect.class, ConvertingAsyncEngineBuilderFactory.class.getName())
                                    .using(Configuration.empty()
                                            .withSystemProperties(Function.identity())
                                            .edit()
                                            .with(Configuration.from(configuration))
                                            .build().asProperties())
                                    .using(this.stateHandler.connectorCallback(engineManifest, this))
                                    .using(this.stateHandler.completionCallback(engineManifest, this)), participants)
                            .notifying(consumer), shutdown)
                    .build();
        };
        this.connector = connector;
        this.engineManifest = engineManifest;
    }

    SourceRecordDebezium(Map<String, String> configuration,
                         ChangeConsumer batchConsumer,
                         Connector connector,
                         StateHandler stateHandler,
                         EngineManifest engineManifest,
                         List<ShutdownInvoker> shutdown,
                         List<CommitParticipant> participants) {
        this.configuration = configuration;
        this.connector = connector;
        this.stateHandler = stateHandler;
        this.engineManifest = engineManifest;
        this.engineInstance = () -> {
            LOGGER.trace("Creating SourceRecordDebezium for engine {}", engineManifest);
            return ShutdownInvokers
                    .apply(CommitParticipants
                            .using(DebeziumEngine.create(Connect.class, Connect.class, Connect.class, ConvertingAsyncEngineBuilderFactory.class.getName())
                                    .using(Configuration.empty()
                                            .withSystemProperties(Function.identity())
                                            .edit()
                                            .with(Configuration.from(configuration))
                                            .build().asProperties())
                                    .using(this.stateHandler.connectorCallback(engineManifest, this))
                                    .using(this.stateHandler.completionCallback(engineManifest, this)), participants)
                            .notifying(batchConsumer), shutdown)
                    .build();
        };
    }

    @Override
    public Signaler signaler() {
        return getEngine().getSignaler();
    }

    @Override
    public Map<String, String> configuration() {
        return configuration;
    }

    @Override
    public DebeziumStatus status() {
        return stateHandler.get(engineManifest);
    }

    @Override
    public Connector connector() {
        return connector;
    }

    @Override
    public EngineManifest manifest() {
        return engineManifest;
    }

    protected void run() {
        this.engine = this.engineInstance.get();
        getEngine().run();
    }

    protected void close() throws IOException {
        getEngine().close();
    }

    private DebeziumEngine<?> getEngine() {
        if (engine == null) {
            throw new IllegalStateException("Debezium Engine is not started");
        }

        return engine;
    }

}
