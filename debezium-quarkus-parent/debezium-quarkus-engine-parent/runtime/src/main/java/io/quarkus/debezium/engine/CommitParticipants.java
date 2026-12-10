/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.quarkus.debezium.engine;

import java.util.Comparator;
import java.util.List;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.Bean;

import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.DebeziumEngine.CommitParticipant;
import io.debezium.runtime.EngineManifest;
import io.debezium.runtime.events.Engine;

/**
 * Selects the {@link CommitParticipant} beans of an engine and registers them on the engine builder.
 * <p>
 * A bean belongs to the engine that its {@link Engine} qualifier names. A bean without that qualifier belongs to the default
 * engine only, because a participant keeps the state of one engine and one instance can't be prepared by two engines.
 * <p>
 * The participants of an engine are ordered by {@link CommitParticipant#name()}, so the engine prepares them in the
 * same order at every start.
 */
final class CommitParticipants {

    private CommitParticipants() {
    }

    /**
     * @param participants all the participant beans, injected with {@code @Any}
     * @param manifest the engine
     * @return the participants of the engine, ordered by name
     */
    static List<CommitParticipant> select(Instance<CommitParticipant> participants, EngineManifest manifest) {
        return participants.handlesStream()
                .filter(handle -> manifest.id().equals(engineOf(handle.getBean())))
                .map(Instance.Handle::get)
                .sorted(Comparator.comparing(CommitParticipant::name))
                .toList();
    }

    /**
     * @param bean a participant bean
     * @return the id of the engine that the {@link Engine} qualifier names, or the default engine when there is none
     */
    private static String engineOf(Bean<?> bean) {
        return bean.getQualifiers()
                .stream()
                .filter(qualifier -> qualifier instanceof Engine)
                .map(qualifier -> ((Engine) qualifier).value())
                .findFirst()
                .orElse(EngineManifest.DEFAULT.id());
    }

    /**
     * @param builder the builder of the engine
     * @param participants the participants, registered in this order
     * @return the same builder, for chaining
     * @param <R> the record type of the engine
     */
    static <R> DebeziumEngine.Builder<R> using(DebeziumEngine.Builder<R> builder, List<CommitParticipant> participants) {
        DebeziumEngine.Builder<R> result = builder;
        for (CommitParticipant participant : participants) {
            result = result.using(participant);
        }
        return result;
    }
}
