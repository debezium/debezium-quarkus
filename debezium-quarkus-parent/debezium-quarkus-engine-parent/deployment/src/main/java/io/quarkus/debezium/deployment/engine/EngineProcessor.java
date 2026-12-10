/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.quarkus.debezium.deployment.engine;

import static io.debezium.config.CommonConnectorConfig.TOPIC_NAMING_STRATEGY;
import static io.debezium.embedded.EmbeddedEngineConfig.OFFSET_STORAGE;
import static io.debezium.relational.HistorizedRelationalDatabaseConnectorConfig.SCHEMA_HISTORY;
import static io.quarkus.debezium.deployment.engine.ClassesInConfigurationHandler.POST_PROCESSOR;
import static io.quarkus.debezium.deployment.engine.ClassesInConfigurationHandler.PREDICATE;
import static io.quarkus.debezium.deployment.engine.ClassesInConfigurationHandler.TRANSFORM;
import static io.quarkus.deployment.annotations.ExecutionTime.RUNTIME_INIT;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Modifier;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Singleton;

import org.apache.kafka.common.security.authenticator.SaslClientAuthenticator;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.rest.entities.ConfigInfo;
import org.apache.kafka.connect.runtime.rest.entities.ConfigInfos;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.transforms.predicates.TopicNameMatches;
import org.jboss.jandex.AnnotationValue;
import org.jboss.jandex.CompositeIndex;
import org.jboss.jandex.DotName;
import org.jboss.jandex.Index;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Indexer;
import org.jboss.jandex.Type;

import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.base.QueueProvider;
import io.debezium.connector.base.QueueProviderService;
import io.debezium.connector.common.BaseSourceConnector;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.heartbeat.DebeziumHeartbeatFactory;
import io.debezium.metadata.ComponentMetadataProvider;
import io.debezium.pipeline.notification.channels.NotificationChannel;
import io.debezium.pipeline.signal.actions.SignalActionProvider;
import io.debezium.pipeline.signal.channels.SignalChannelReader;
import io.debezium.pipeline.txmetadata.spi.TransactionMetadataFactory;
import io.debezium.processors.spi.PostProcessor;
import io.debezium.relational.TableMappingStorage;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.runtime.CapturingFilterStrategy;
import io.debezium.runtime.DebeziumConnectorRegistry;
import io.debezium.runtime.EngineManifest;
import io.debezium.runtime.FieldFilterStrategy;
import io.debezium.runtime.ShutdownCondition.Phase;
import io.debezium.runtime.configuration.DebeziumEngineBuildTimeConfiguration;
import io.debezium.runtime.configuration.DebeziumEngineConfiguration;
import io.debezium.runtime.events.DefaultEngine;
import io.debezium.runtime.events.Engine;
import io.debezium.service.spi.ServiceProviderContributor;
import io.debezium.snapshot.spi.SnapshotLock;
import io.debezium.snapshot.spi.SnapshotQuery;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.snapshot.Snapshotter;
import io.debezium.spi.storage.OffsetStoreProvider;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.AutoInjectAnnotationBuildItem;
import io.quarkus.arc.deployment.BeanContainerBuildItem;
import io.quarkus.arc.deployment.BeanDiscoveryFinishedBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem.BeanClassAnnotationExclusion;
import io.quarkus.arc.processor.BeanInfo;
import io.quarkus.arc.processor.DotNames;
import io.quarkus.debezium.deployment.dotnames.DebeziumDotNames;
import io.quarkus.debezium.deployment.items.DebeziumConnectorBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumExtensionNameBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumGeneratedCustomConverterBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumGeneratedInvokerBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumGeneratedPostProcessorBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumGeneratedSchemaChangeBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumGeneratedShutdownBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumMediatorBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumReflectiveTypeBuildItem;
import io.quarkus.debezium.engine.CompatibleModeConnectorRecorder;
import io.quarkus.debezium.engine.ConfiguredConnector;
import io.quarkus.debezium.engine.DebeziumConnectorsRegistryProducer;
import io.quarkus.debezium.engine.DebeziumFactory;
import io.quarkus.debezium.engine.DebeziumRecorder;
import io.quarkus.debezium.engine.DefaultStateHandler;
import io.quarkus.debezium.engine.capture.CapturingEventInvokerRegistryProducer;
import io.quarkus.debezium.engine.capture.CapturingEventsInvokerRegistryProducer;
import io.quarkus.debezium.engine.capture.CapturingFilterEventsInvokerRegistryProducer;
import io.quarkus.debezium.engine.capture.CapturingFilterInvokerRegistryProducer;
import io.quarkus.debezium.engine.capture.CapturingInvoker;
import io.quarkus.debezium.engine.capture.CapturingObjectInvokerRegistryProducer;
import io.quarkus.debezium.engine.capture.DynamicCapturingInvokerSupplier;
import io.quarkus.debezium.engine.capture.consumer.GeneralChangeConsumerProducer;
import io.quarkus.debezium.engine.capture.consumer.SourceRecordEventProducer;
import io.quarkus.debezium.engine.converter.custom.DynamicCustomConverterSupplier;
import io.quarkus.debezium.engine.deserializer.CapturingEventDeserializerRegistryProducer;
import io.quarkus.debezium.engine.deserializer.ObjectMapperDeserializer;
import io.quarkus.debezium.engine.post.processing.DynamicPostProcessingSupplier;
import io.quarkus.debezium.engine.relational.converter.QuarkusCustomConverter;
import io.quarkus.debezium.engine.relational.converter.QuarkusCustomConverters;
import io.quarkus.debezium.engine.schemachange.DynamicSchemaChangeInvokerSupplier;
import io.quarkus.debezium.engine.schemachange.SchemaChangeInvoker;
import io.quarkus.debezium.engine.shutdown.DynamicShutdownInvokerSupplier;
import io.quarkus.debezium.engine.shutdown.ShutdownInvoker;
import io.quarkus.debezium.heartbeat.ArcHeartbeatFactory;
import io.quarkus.debezium.heartbeat.QuarkusHeartbeatEmitter;
import io.quarkus.debezium.notification.DefaultNotificationHandler;
import io.quarkus.debezium.notification.QuarkusNotificationChannel;
import io.quarkus.debezium.notification.SnapshotHandler;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.GeneratedClassGizmoAdaptor;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.GeneratedClassBuildItem;
import io.quarkus.deployment.builditem.ShutdownContextBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageConfigBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.pkg.builditem.CurateOutcomeBuildItem;
import io.quarkus.deployment.pkg.steps.NativeOrNativeSourcesBuild;
import io.quarkus.deployment.recording.RecorderContext;
import io.quarkus.maven.dependency.ResolvedDependency;
import io.quarkus.paths.PathVisit;

public class EngineProcessor {

    public static final List<String> PROPERTIES_WITH_CLASSES = List.of(
            SCHEMA_HISTORY.name(),
            TOPIC_NAMING_STRATEGY.name(),
            OFFSET_STORAGE.name());
    public static final String DEBEZIUM_GROUP_ID = "io.debezium";
    public static final String DEBEZIUM_CONNECTOR_PACKAGE = "debezium-connector";

    private static final String TRACING_PACKAGE = "io.debezium.transforms.tracing.";
    private static final Set<String> TRACING_DEPENDENT_CLASSES = Set.of(
            "io.debezium.transforms.outbox.EventRouter",
            "io.debezium.connector.mongodb.transforms.outbox.MongoEventRouter");

    /**
     * Types whose implementations are loaded through a {@link ServiceLoader}.
     */
    private static final List<Class<?>> SERVICE_LOADED_TYPES = List.of(
            DebeziumEngine.BuilderFactory.class,
            NotificationChannel.class,
            OffsetStoreProvider.class,
            QueueProvider.class,
            ServiceProviderContributor.class,
            SignalActionProvider.class,
            SignalChannelReader.class,
            SnapshotLock.class,
            SnapshotQuery.class,
            Snapshotter.class,
            SourceConnector.class);

    /**
     * Types whose implementations are instantiated from a class name, usually one given in the configuration.
     */
    private static final List<Class<?>> CONFIGURED_TYPES = List.of(
            BaseSourceTask.class,
            CustomConverter.class,
            OffsetCommitPolicy.class,
            PostProcessor.class,
            SchemaHistory.class,
            SourceInfoStructMaker.class,
            SourceTask.class,
            TableMappingStorage.class,
            TopicNamingStrategy.class,
            TransactionMetadataFactory.class);

    @BuildStep
    void features(BuildProducer<FeatureBuildItem> producer, List<DebeziumExtensionNameBuildItem> debeziumExtensionNameBuildItems) {
        debeziumExtensionNameBuildItems
                .forEach(item -> producer.produce(new FeatureBuildItem("debezium-" + item.getName())));
    }

    @BuildStep
    AutoInjectAnnotationBuildItem autoInjectEngine() {
        return new AutoInjectAnnotationBuildItem(DotName.createSimple(Engine.class));
    }

    @BuildStep
    void engine(BuildProducer<AdditionalBeanBuildItem> additionalBeanProducer,
                List<DebeziumConnectorBuildItem> debeziumConnectorBuildItems) {
        debeziumConnectorBuildItems
                .forEach(item -> additionalBeanProducer
                        .produce(AdditionalBeanBuildItem
                                .builder()
                                .addBeanClasses(item.producer())
                                .setUnremovable()
                                .setDefaultScope(DotNames.APPLICATION_SCOPED)
                                .build()));

        additionalBeanProducer.produce(AdditionalBeanBuildItem.unremovableOf(Engine.class));
        additionalBeanProducer.produce(AdditionalBeanBuildItem.unremovableOf(DefaultEngine.class));
        additionalBeanProducer.produce(AdditionalBeanBuildItem.unremovableOf(ConfiguredConnector.class));

        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .addBeanClasses(CapturingEventDeserializerRegistryProducer.class)
                .setDefaultScope(DotNames.APPLICATION_SCOPED)
                .setUnremovable()
                .build());

        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .addBeanClasses(
                        CapturingEventInvokerRegistryProducer.class,
                        CapturingFilterInvokerRegistryProducer.class,
                        CapturingFilterEventsInvokerRegistryProducer.class,
                        CapturingObjectInvokerRegistryProducer.class,
                        CapturingEventsInvokerRegistryProducer.class)
                .setDefaultScope(DotNames.APPLICATION_SCOPED)
                .setUnremovable()
                .build());

        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .addBeanClasses(
                        SourceRecordEventProducer.class,
                        GeneralChangeConsumerProducer.class)
                .setDefaultScope(DotNames.APPLICATION_SCOPED)
                .setUnremovable()
                .build());

        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .addBeanClass(DebeziumConnectorsRegistryProducer.class)
                .setDefaultScope(DotNames.SINGLETON)
                .setUnremovable()
                .build());

        // Beans that will be injected by child modules
        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .addBeanClasses(DefaultStateHandler.class)
                .build());

        additionalBeanProducer.produce(AdditionalBeanBuildItem
                .builder()
                .setUnremovable()
                .addBeanClasses(DebeziumFactory.class)
                .build());

        additionalBeanProducer.produce(AdditionalBeanBuildItem.builder()
                .addBeanClasses(
                        DefaultNotificationHandler.class,
                        SnapshotHandler.class,
                        QuarkusNotificationChannel.class,
                        QuarkusHeartbeatEmitter.class,
                        QuarkusCustomConverters.class,
                        ArcHeartbeatFactory.class)
                .setUnremovable()
                .build());
    }

    @BuildStep(onlyIf = DebeziumCompatibility.DebeziumCompatibilityDisabled.class)
    @Record(ExecutionTime.RUNTIME_INIT)
    void produceRegistriesForCompatibilityMode(RecorderContext recorderContext,
                                               BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer,
                                               CompatibleModeConnectorRecorder recorder,
                                               CurateOutcomeBuildItem curateOutcomeBuildItem,
                                               List<DebeziumConnectorBuildItem> debeziumConnectorBuildItems) {

        var sourceConnectorsDependencies = curateOutcomeBuildItem
                .getApplicationModel()
                .getDependencies()
                .stream()
                .filter(archive -> archive.getKey() != null &&
                        archive.getKey().getGroupId().equals(DEBEZIUM_GROUP_ID) &&
                        archive.getKey().getArtifactId().contains(DEBEZIUM_CONNECTOR_PACKAGE))
                .toList();

        List<String> sourceConnectorClasses = sourceConnectorsDependencies
                .stream()
                .map(connectorDependency -> connectorDependency.getResolvedPaths().getSinglePath())
                .map(this::extractSourceConnector)
                .flatMap(Optional::stream)
                .toList();

        List<String> extensionConnectorClasses = debeziumConnectorBuildItems
                .stream()
                .map(item -> item.getConnector().getName())
                .toList();

        List<String> compatibleConnectorClass = sourceConnectorClasses
                .stream()
                .filter(sourceConnector -> !extensionConnectorClasses.contains(sourceConnector))
                .toList();

        // a connector.class that is neither provided by an extension nor found among the dependencies
        // (e.g. a connector jar added to the lib/ directory of a Debezium Server distribution) is only
        // known at runtime: it is resolved from the configuration by one of the registries below
        List<String> knownConnectorClasses = Stream
                .concat(extensionConnectorClasses.stream(), sourceConnectorClasses.stream())
                .distinct()
                .toList();

        // with only one connector, It's possible to infer from the dependency the connector class
        if (compatibleConnectorClass.size() == 1) {
            String inferredConnectorClass = compatibleConnectorClass.get(0);

            syntheticBeanBuildItemBuildProducer.produce(
                    SyntheticBeanBuildItem.configure(DebeziumConnectorRegistry.class)
                            .scope(Singleton.class)
                            .unremovable()
                            .supplier(recorder.inferredEngine(knownConnectorClasses
                                    .stream()
                                    .filter(sourceConnector -> !sourceConnector.equals(inferredConnectorClass))
                                    .toList(), inferredConnectorClass))
                            .named(DebeziumConnectorRegistry.class.getName() + inferredConnectorClass)
                            .setRuntimeInit()
                            .done());
        }
        else {
            compatibleConnectorClass
                    .forEach(sourceConnector -> syntheticBeanBuildItemBuildProducer.produce(
                            SyntheticBeanBuildItem.configure(DebeziumConnectorRegistry.class)
                                    .scope(Singleton.class)
                                    .unremovable()
                                    .supplier(recorder.engine(
                                            (Class<? extends BaseSourceConnector>) recorderContext.classProxy(sourceConnector)))
                                    .named(DebeziumConnectorRegistry.class.getName() + sourceConnector)
                                    .setRuntimeInit()
                                    .done()));

            // qualified, so that it never makes an unqualified DebeziumConnectorRegistry injection ambiguous
            syntheticBeanBuildItemBuildProducer.produce(
                    SyntheticBeanBuildItem.configure(DebeziumConnectorRegistry.class)
                            .scope(Singleton.class)
                            .unremovable()
                            .addQualifier(ConfiguredConnector.class)
                            .supplier(recorder.configuredEngine(knownConnectorClasses))
                            .named(DebeziumConnectorRegistry.class.getName() + "configured")
                            .setRuntimeInit()
                            .done());
        }
    }

    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    void startEngine(BeanContainerBuildItem beanContainerBuildItem,
                     DebeziumRecorder recorder,
                     ShutdownContextBuildItem shutdownContextBuildItem) {
        recorder.startEngine(shutdownContextBuildItem, beanContainerBuildItem.getValue());
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    NativeImageConfigBuildItem nativeImageConfiguration() {
        return NativeImageConfigBuildItem.builder()
                .addRuntimeInitializedClass("org.apache.kafka.common.security.authenticator.SaslClientAuthenticator")
                .addRuntimeInitializedClass("io.debezium.connector.common.UUIDUtils")
                .build();
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerNativeImageResources(BuildProducer<NativeImageResourceBuildItem> resources) {
        SERVICE_LOADED_TYPES.forEach(type -> resources.produce(new NativeImageResourceBuildItem("META-INF/services/" + type.getName())));
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerReflectiveTypes(BuildProducer<DebeziumReflectiveTypeBuildItem> reflectiveTypes) {
        Stream.concat(SERVICE_LOADED_TYPES.stream(), CONFIGURED_TYPES.stream())
                .forEach(type -> reflectiveTypes.produce(new DebeziumReflectiveTypeBuildItem(type)));
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerImplementationsOfReflectiveTypes(CombinedIndexBuildItem combinedIndexBuildItem,
                                                  CurateOutcomeBuildItem curateOutcomeBuildItem,
                                                  List<DebeziumReflectiveTypeBuildItem> reflectiveTypes,
                                                  Capabilities capabilities,
                                                  BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        // the Debezium artifacts don't ship a Jandex index; they are indexed here rather than through an
        // IndexDependencyBuildItem, so that they don't become bean archives as a side effect
        final IndexView index = CompositeIndex.create(combinedIndexBuildItem.getIndex(), indexDebeziumDependencies(curateOutcomeBuildItem));

        final Set<String> classNames = new TreeSet<>();
        for (DebeziumReflectiveTypeBuildItem reflectiveType : reflectiveTypes) {
            final DotName type = reflectiveType.type();
            classNames.add(type.toString());
            Stream.concat(index.getAllKnownImplementors(type).stream(), index.getAllKnownSubclasses(type).stream())
                    .filter(clazz -> !clazz.isInterface() && !Modifier.isAbstract(clazz.flags()))
                    .map(clazz -> clazz.name().toString())
                    .filter(className -> isOptionalDependencyPresent(capabilities, className))
                    .forEach(classNames::add);
        }

        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(classNames.toArray(new String[0]))
                .reason(getClass().getName())
                .build());
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerDebeziumComponents(Capabilities capabilities,
                                    BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        final Set<String> classNames = new TreeSet<>();
        for (ComponentMetadataProvider provider : ServiceLoader.load(ComponentMetadataProvider.class, Thread.currentThread().getContextClassLoader())) {
            provider.getConnectorMetadata()
                    .stream()
                    .map(metadata -> metadata.getComponentDescriptor().getClassName())
                    .filter(className -> isOptionalDependencyPresent(capabilities, className))
                    .forEach(classNames::add);
        }

        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(classNames.toArray(new String[0]))
                .reason(getClass().getName())
                .build());
    }

    private static boolean isOptionalDependencyPresent(Capabilities capabilities, String className) {
        final boolean dependsOnTracing = className.startsWith(TRACING_PACKAGE) || TRACING_DEPENDENT_CLASSES.contains(className);
        return !dependsOnTracing || capabilities.isPresent(Capability.OPENTELEMETRY_TRACER);
    }

    private Index indexDebeziumDependencies(CurateOutcomeBuildItem curateOutcomeBuildItem) {
        final Indexer indexer = new Indexer();
        curateOutcomeBuildItem.getApplicationModel()
                .getRuntimeDependencies()
                .stream()
                .filter(dependency -> dependency.getGroupId().equals(DEBEZIUM_GROUP_ID) || dependency.getGroupId().startsWith(DEBEZIUM_GROUP_ID + "."))
                .map(ResolvedDependency::getContentTree)
                .forEach(contentTree -> contentTree.walk(visit -> indexClass(indexer, visit)));
        return indexer.complete();
    }

    private static void indexClass(Indexer indexer, PathVisit visit) {
        if (visit.getRelativePath("/").endsWith(".class")) {
            try (InputStream stream = Files.newInputStream(visit.getPath())) {
                indexer.index(stream);
            }
            catch (IOException e) {
                throw new UncheckedIOException("Failed to index " + visit.getPath(), e);
            }
        }
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerClassesThatAreLoadedThroughReflection(
                                                       CombinedIndexBuildItem indexBuildItem,
                                                       BuildProducer<ReflectiveClassBuildItem> reflectiveClasses,
                                                       DebeziumEngineBuildTimeConfiguration debeziumEngineConfiguration) {

        List<String> classesAnnotatedWithInjectService = DebeziumDotNames.ANNOTATED_WITH_INJECT_SERVICE
                .stream()
                .map(DotName::toString)
                .toList();

        reflectiveClasses.produce(ReflectiveClassBuildItem
                .builder(classesAnnotatedWithInjectService.toArray(new String[0]))
                .reason(DebeziumDotNames.DEBEZIUM_ENGINE_PROCESSOR.toString())
                .constructors(false).methods().build());

        TRANSFORM.extract(debeziumEngineConfiguration.defaultConfiguration())
                .forEach(transform -> reflectiveClasses.produce(ReflectiveClassBuildItem
                        .builder(transform)
                        .reason(getClass().getName())
                        .build()));

        PREDICATE.extract(debeziumEngineConfiguration.defaultConfiguration())
                .forEach(predicate -> reflectiveClasses.produce(ReflectiveClassBuildItem
                        .builder(predicate)
                        .reason(getClass().getName())
                        .build()));

        debeziumEngineConfiguration
                .defaultConfiguration()
                .entrySet()
                .stream()
                .filter(property -> PROPERTIES_WITH_CLASSES.contains(property.getKey()))
                .forEach(item -> reflectiveClasses.produce(ReflectiveClassBuildItem
                        .builder(item.getValue())
                        .reason(getClass().getName())
                        .constructors(true)
                        .methods(true)
                        .fields(true)
                        .build()));

        debeziumEngineConfiguration
                .capturing()
                .values()
                .stream()
                .flatMap(capturing -> capturing.configurations().entrySet().stream())
                .filter(property -> PROPERTIES_WITH_CLASSES.contains(property.getKey()))
                .forEach(item -> reflectiveClasses.produce(ReflectiveClassBuildItem
                        .builder(item.getValue())
                        .reason(getClass().getName())
                        .constructors(true)
                        .methods(true)
                        .fields(true)
                        .build()));

        POST_PROCESSOR.extract(debeziumEngineConfiguration.defaultConfiguration())
                .forEach(postProcessor -> reflectiveClasses.produce(ReflectiveClassBuildItem
                        .builder(postProcessor)
                        .reason(getClass().getName())
                        .build()));

        extractClassToDeserialize(indexBuildItem)
                .forEach(clazz -> reflectiveClasses.produce(
                        ReflectiveClassBuildItem
                                .builder(clazz.asClassType().toString())
                                .reason(getClass().getName())
                                .constructors(true)
                                .methods(true)
                                .fields(true)
                                .build()));

        extractDeserializers(debeziumEngineConfiguration)
                .forEach(deserializer -> reflectiveClasses.produce(
                        ReflectiveClassBuildItem
                                .builder(deserializer)
                                .reason(getClass().getName())
                                .build()));

        debeziumEngineConfiguration.capturing().values()
                .stream()
                .flatMap(capturing -> capturing.deserializers().values().stream())
                .map(DebeziumEngineConfiguration.DeserializerConfiguration::deserializer)
                .forEach(deserializer -> reflectiveClasses.produce(
                        ReflectiveClassBuildItem
                                .builder(deserializer)
                                .reason(getClass().getName())
                                .build()));

        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(ConfigInfo.class).methods(true).build());
        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(ConfigInfos.class).methods(true).build());

        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(
                "java.util.HashMap",
                "[B").serialization().build());

        // classes that are neither an implementation of a reflective type nor published as a Debezium component
        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(
                QueueProviderService.class,
                SaslClientAuthenticator.class,
                JsonConverter.class,
                TopicNameMatches.class)
                .reason(getClass().getName())
                .build());
    }

    private List<Type> extractClassToDeserialize(CombinedIndexBuildItem indexBuildItem) {
        return indexBuildItem
                .getIndex()
                .getAllKnownSubclasses(DotName.createSimple(ObjectMapperDeserializer.class))
                .stream()
                .flatMap(clazz -> clazz.superClassType().asParameterizedType().arguments().stream())
                .toList();
    }

    private List<String> extractDeserializers(DebeziumEngineBuildTimeConfiguration debeziumEngineConfiguration) {
        return debeziumEngineConfiguration
                .capturing()
                .values()
                .stream()
                .filter(capturing -> capturing.destination().isPresent() && capturing.deserializer().isPresent())
                .map(DebeziumEngineConfiguration.Capturing::deserializer)
                .flatMap(Optional::stream)
                .toList();
    }

    @BuildStep
    public void generateInvokers(List<DebeziumMediatorBuildItem> mediatorBuildItems,
                                 BuildProducer<GeneratedClassBuildItem> generatedClassBuildItemBuildProducer,
                                 BuildProducer<ReflectiveClassBuildItem> reflectiveClassBuildItemBuildProducer,
                                 BuildProducer<DebeziumGeneratedInvokerBuildItem> debeziumGeneratedInvokerBuildItemBuildProducer,
                                 BuildProducer<DebeziumGeneratedCustomConverterBuildItem> debeziumGeneratedCustomConverterBuildItemBuildProducer,
                                 BuildProducer<DebeziumGeneratedPostProcessorBuildItem> debeziumGeneratedPostProcessorBuildItemmBuildProducer) {
        GeneratedClassGizmoAdaptor classOutput = new GeneratedClassGizmoAdaptor(generatedClassBuildItemBuildProducer,
                true);

        CapturingInvokerGenerator capturingInvokerGenerator = new MultipleCapturingInvokerGenerators(
                new CapturingEventGenerator(classOutput),
                new CapturingObjectInvokerGenerator(classOutput),
                new CapturingEventsGenerator(classOutput));

        PostProcessorGenerator postProcessorGenerator = new PostProcessorGenerator(classOutput);
        CustomConverterGenerator customConverterGenerator = new CustomConverterGenerator(classOutput);

        Map<Type, DebeziumMediatorBuildItem> fieldFilterStrategyByClassName = mediatorBuildItems.stream()
                .filter(item -> item.getDotName().equals(DebeziumDotNames.FIELD_FILTER_STRATEGY))
                .collect(Collectors.toMap(item -> item.getBean().getProviderType(), item -> item));

        Map<Type, DebeziumMediatorBuildItem> capturingFilterByClassName = mediatorBuildItems.stream()
                .filter(item -> item.getDotName().equals(DebeziumDotNames.CAPTURING_FILTER_STRATEGY))
                .collect(Collectors.toMap(item -> item.getBean().getProviderType(), item -> item));

        mediatorBuildItems.forEach(item -> {
            if (item.getDotName().equals(DebeziumDotNames.CAPTURING)) {
                BeanInfo filter = Optional.ofNullable(item.getMethodInfo().annotation(DebeziumDotNames.CAPTURING).value("filter"))
                        .map(AnnotationValue::asClass)
                        .map(capturingFilterByClassName::get)
                        .map(DebeziumMediatorBuildItem::getBean)
                        .orElse(null);

                if (filter != null) {
                    var annotation = item.getMethodInfo().annotation(DebeziumDotNames.CAPTURING);
                    if (annotation.value("destination") != null || annotation.value("engine") != null) {
                        throw new IllegalArgumentException(
                                "@Capturing on method " + item.getMethodInfo().declaringClass().name() + "."
                                        + item.getMethodInfo().name()
                                        + " cannot set 'destination' or 'engine' when 'filter' is specified");
                    }
                }

                GeneratedClassMetaData metadata = capturingInvokerGenerator.generate(item.getMethodInfo(),
                        item.getBean(), filter);
                debeziumGeneratedInvokerBuildItemBuildProducer.produce(new DebeziumGeneratedInvokerBuildItem(metadata.generatedClassName(),
                        metadata.mediator(), metadata.getShortIdentifier(), metadata.clazz(), filter));
                reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(metadata.generatedClassName()).build());
            }

            if (item.getDotName().equals(DebeziumDotNames.POST_PROCESSING)) {
                GeneratedClassMetaData metaData = postProcessorGenerator.generate(item.getMethodInfo(), item.getBean());

                debeziumGeneratedPostProcessorBuildItemmBuildProducer.produce(new DebeziumGeneratedPostProcessorBuildItem(
                        metaData.generatedClassName(),
                        metaData.mediator(),
                        metaData.getShortIdentifier()));

                reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(metaData.generatedClassName()).build());
            }

            if (item.getDotName().equals(DebeziumDotNames.CUSTOM_CONVERTER)) {
                BeanInfo filter = Optional.ofNullable(item.getMethodInfo().annotation(DebeziumDotNames.CUSTOM_CONVERTER).value("filter"))
                        .map(AnnotationValue::asClass)
                        .map(fieldFilterStrategyByClassName::get)
                        .map(DebeziumMediatorBuildItem::getBean)
                        .orElse(null);

                GeneratedConverterClassMetaData metaData = customConverterGenerator.generate(item.getMethodInfo(), item.getBean(), filter);
                debeziumGeneratedCustomConverterBuildItemBuildProducer.produce(new DebeziumGeneratedCustomConverterBuildItem(
                        metaData.generatedClassName(),
                        metaData.binder(),
                        metaData.getShortIdentifier(),
                        metaData.filter()));

                reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(metaData.generatedClassName()).build());
            }

        });
    }

    @BuildStep
    @Record(RUNTIME_INIT)
    public void injectInvokers(
                               DynamicCapturingInvokerSupplier dynamicCapturingInvokerSupplier,
                               RecorderContext recorderContext,
                               List<DebeziumGeneratedInvokerBuildItem> debeziumGeneratedInvokerBuildItems,
                               BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer) {
        debeziumGeneratedInvokerBuildItems.forEach(item -> syntheticBeanBuildItemBuildProducer.produce(
                SyntheticBeanBuildItem.configure(item.getClazz())
                        .setRuntimeInit()
                        .scope(ApplicationScoped.class)
                        .unremovable()
                        .supplier(dynamicCapturingInvokerSupplier.createInvoker(
                                recorderContext.classProxy(item.getMediator().getImplClazz().name().toString()),
                                item.getFilter() != null ? recorderContext.classProxy(item.getFilter().getImplClazz().name().toString()) : null,
                                (Class<? extends CapturingInvoker<?>>) recorderContext.classProxy(item.getGeneratedClassName())))
                        .named(DynamicCapturingInvokerSupplier.BASE_NAME + item.getMediator().getImplClazz().name() + item.getId())
                        .done()));
    }

    @BuildStep
    public void generateShutdownInvokers(List<DebeziumMediatorBuildItem> mediatorBuildItems,
                                         BuildProducer<GeneratedClassBuildItem> generatedClassBuildItemBuildProducer,
                                         BuildProducer<ReflectiveClassBuildItem> reflectiveClassBuildItemBuildProducer,
                                         BuildProducer<DebeziumGeneratedShutdownBuildItem> debeziumGeneratedShutdownBuildItemBuildProducer) {
        List<DebeziumMediatorBuildItem> shutdownMediators = mediatorBuildItems.stream()
                .filter(item -> item.getDotName().equals(DebeziumDotNames.SHUTDOWN_CONDITION))
                .toList();

        shutdownMediators.forEach(item -> ShutdownInvokerGenerator.validate(item.getMethodInfo()));

        Map<Phase, List<DebeziumMediatorBuildItem>> byPhase = shutdownMediators.stream()
                .collect(Collectors.groupingBy(EngineProcessor::shutdownPhase));

        byPhase.forEach((phase, items) -> {
            if (items.size() > 1) {
                throw new IllegalArgumentException("only one @ShutdownCondition(" + phase + ") method is allowed, found "
                        + items.stream()
                                .map(item -> item.getMethodInfo().declaringClass().name() + "." + item.getMethodInfo().name())
                                .collect(Collectors.joining(", ")));
            }
        });

        GeneratedClassGizmoAdaptor classOutput = new GeneratedClassGizmoAdaptor(generatedClassBuildItemBuildProducer, true);
        ShutdownInvokerGenerator generator = new ShutdownInvokerGenerator(classOutput);

        shutdownMediators.forEach(item -> {
            GeneratedClassMetaData metadata = generator.generate(item.getMethodInfo(), item.getBean(), shutdownPhase(item));

            debeziumGeneratedShutdownBuildItemBuildProducer.produce(new DebeziumGeneratedShutdownBuildItem(
                    metadata.generatedClassName(),
                    metadata.mediator(),
                    metadata.getShortIdentifier()));

            reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(metadata.generatedClassName()).build());
        });
    }

    @BuildStep
    @Record(RUNTIME_INIT)
    public void injectShutdownInvokers(
                                       RecorderContext recorderContext,
                                       BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer,
                                       DynamicShutdownInvokerSupplier dynamicShutdownInvokerSupplier,
                                       List<DebeziumGeneratedShutdownBuildItem> debeziumGeneratedShutdownBuildItems) {
        debeziumGeneratedShutdownBuildItems.forEach(item -> syntheticBeanBuildItemBuildProducer.produce(
                SyntheticBeanBuildItem.configure(ShutdownInvoker.class)
                        .setRuntimeInit()
                        .scope(ApplicationScoped.class)
                        .unremovable()
                        .supplier(dynamicShutdownInvokerSupplier.createInvoker(
                                recorderContext.classProxy(item.getMediator().getImplClazz().name().toString()),
                                (Class<? extends ShutdownInvoker>) recorderContext.classProxy(item.getGeneratedClassName())))
                        .named(DynamicShutdownInvokerSupplier.BASE_NAME + item.getMediator().getImplClazz().name() + item.getId())
                        .done()));
    }

    private static Phase shutdownPhase(DebeziumMediatorBuildItem item) {
        return Phase.valueOf(item.getMethodInfo().annotation(DebeziumDotNames.SHUTDOWN_CONDITION).value().asEnum());
    }

    @BuildStep
    public void generateSchemaChangeInvokers(List<DebeziumMediatorBuildItem> mediatorBuildItems,
                                             BuildProducer<GeneratedClassBuildItem> generatedClassBuildItemBuildProducer,
                                             BuildProducer<ReflectiveClassBuildItem> reflectiveClassBuildItemBuildProducer,
                                             BuildProducer<DebeziumGeneratedSchemaChangeBuildItem> debeziumGeneratedSchemaChangeBuildItemBuildProducer) {
        List<DebeziumMediatorBuildItem> schemaChangeMediators = mediatorBuildItems.stream()
                .filter(item -> item.getDotName().equals(DebeziumDotNames.CAPTURING_SCHEMA_CHANGE))
                .toList();

        schemaChangeMediators.forEach(item -> SchemaChangeInvokerGenerator.validate(item.getMethodInfo()));

        GeneratedClassGizmoAdaptor classOutput = new GeneratedClassGizmoAdaptor(generatedClassBuildItemBuildProducer, true);
        SchemaChangeInvokerGenerator generator = new SchemaChangeInvokerGenerator(classOutput);

        schemaChangeMediators.forEach(item -> {
            GeneratedClassMetaData metadata = generator.generate(item.getMethodInfo(), item.getBean());

            debeziumGeneratedSchemaChangeBuildItemBuildProducer.produce(new DebeziumGeneratedSchemaChangeBuildItem(
                    metadata.generatedClassName(),
                    metadata.mediator(),
                    metadata.getShortIdentifier()));

            reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(metadata.generatedClassName()).build());
        });
    }

    @BuildStep
    @Record(RUNTIME_INIT)
    public void injectSchemaChangeInvokers(
                                           RecorderContext recorderContext,
                                           BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer,
                                           DynamicSchemaChangeInvokerSupplier dynamicSchemaChangeInvokerSupplier,
                                           List<DebeziumGeneratedSchemaChangeBuildItem> debeziumGeneratedSchemaChangeBuildItems) {
        debeziumGeneratedSchemaChangeBuildItems.forEach(item -> syntheticBeanBuildItemBuildProducer.produce(
                SyntheticBeanBuildItem.configure(SchemaChangeInvoker.class)
                        .setRuntimeInit()
                        .scope(ApplicationScoped.class)
                        .unremovable()
                        .supplier(dynamicSchemaChangeInvokerSupplier.createInvoker(
                                recorderContext.classProxy(item.getMediator().getImplClazz().name().toString()),
                                (Class<? extends SchemaChangeInvoker>) recorderContext.classProxy(item.getGeneratedClassName())))
                        .named(DynamicSchemaChangeInvokerSupplier.BASE_NAME + item.getMediator().getImplClazz().name() + item.getId())
                        .done()));
    }

    @BuildStep
    @Record(RUNTIME_INIT)
    public void injectPostProcessors(
                                     RecorderContext recorderContext,
                                     BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer,
                                     DynamicPostProcessingSupplier dynamicPostProcessingSupplier,
                                     List<DebeziumGeneratedPostProcessorBuildItem> debeziumGeneratedPostProcessorBuildItems) {
        debeziumGeneratedPostProcessorBuildItems.forEach(item -> syntheticBeanBuildItemBuildProducer.produce(
                SyntheticBeanBuildItem.configure(PostProcessor.class)
                        .setRuntimeInit()
                        .scope(ApplicationScoped.class)
                        .unremovable()
                        .supplier(dynamicPostProcessingSupplier.createPostProcessor(
                                recorderContext.classProxy(item.getMediator().getImplClazz().name().toString()),
                                (Class<? extends PostProcessor>) recorderContext.classProxy(item.getGeneratedClassName())))
                        .named(DynamicPostProcessingSupplier.BASE_NAME + item.getMediator().getImplClazz().name() + item.getId())
                        .done()));
    }

    @BuildStep
    @Record(RUNTIME_INIT)
    public void injectCustomConverters(
                                       RecorderContext recorderContext,
                                       BuildProducer<SyntheticBeanBuildItem> syntheticBeanBuildItemBuildProducer,
                                       DynamicCustomConverterSupplier dynamicCustomConverterSupplier,
                                       List<DebeziumGeneratedCustomConverterBuildItem> debeziumGeneratedCustomConverterBuildItems) {
        debeziumGeneratedCustomConverterBuildItems.forEach(item -> syntheticBeanBuildItemBuildProducer.produce(
                SyntheticBeanBuildItem.configure(QuarkusCustomConverter.class)
                        .setRuntimeInit()
                        .scope(ApplicationScoped.class)
                        .unremovable()
                        .supplier(dynamicCustomConverterSupplier.createQuarkusCustomConverter(
                                recorderContext.classProxy(item.getBinder().getImplClazz().name().toString()),
                                item.getFilter() != null ? recorderContext.classProxy(item.getFilter().getImplClazz().name().toString()) : null,
                                (Class<? extends QuarkusCustomConverter>) recorderContext.classProxy(item.getGeneratedClassName())))
                        .named(DynamicCustomConverterSupplier.BASE_NAME + item.getBinder().getImplClazz().name() + item.getId())
                        .done()));
    }

    @BuildStep
    public void extractMediators(BuildProducer<DebeziumMediatorBuildItem> mediatorBuildItemBuildProducer,
                                 BeanDiscoveryFinishedBuildItem beanDiscoveryFinished) {

        DebeziumDotNames dbz = new DebeziumDotNames();

        beanDiscoveryFinished
                .beanStream()
                .classBeans()
                .stream()
                .filter(dbz::filter)
                .flatMap(beanInfo -> beanInfo
                        .getTarget()
                        .map(target -> target.asClass().methods())
                        .stream()
                        .flatMap(Collection::stream)
                        .filter(dbz::filter)
                        .map(methodInfo -> new DebeziumMediatorBuildItem(beanInfo, methodInfo, dbz.get(methodInfo))))
                .forEach(mediatorBuildItemBuildProducer::produce);

        beanDiscoveryFinished
                .beanStream()
                .classBeans()
                .filter(info -> info.getImplClazz().interfaceNames().contains(DebeziumDotNames.FIELD_FILTER_STRATEGY))
                .stream()
                .map(info -> new DebeziumMediatorBuildItem(info, null, DebeziumDotNames.FIELD_FILTER_STRATEGY))
                .forEach(mediatorBuildItemBuildProducer::produce);

        beanDiscoveryFinished
                .beanStream()
                .classBeans()
                .filter(info -> info.getTypes().stream()
                        .anyMatch(type -> type.name().equals(DebeziumDotNames.CAPTURING_FILTER_STRATEGY)))
                .stream()
                .map(info -> new DebeziumMediatorBuildItem(info, null, DebeziumDotNames.CAPTURING_FILTER_STRATEGY))
                .forEach(mediatorBuildItemBuildProducer::produce);
    }

    @BuildStep
    public List<UnremovableBeanBuildItem> removalExclusion() {
        return DebeziumDotNames.dotNames
                .stream()
                .map(dotName -> new UnremovableBeanBuildItem(new BeanClassAnnotationExclusion(dotName)))
                .toList();
    }

    @BuildStep
    public List<UnremovableBeanBuildItem> avoidRemovalIfNotReferenced() {
        return List.of(
                UnremovableBeanBuildItem.beanTypes(FieldFilterStrategy.class),
                UnremovableBeanBuildItem.beanTypes(CapturingFilterStrategy.class),
                UnremovableBeanBuildItem.beanTypes(TopicNamingStrategy.class),
                UnremovableBeanBuildItem.beanTypes(PostProcessor.class),
                UnremovableBeanBuildItem.beanTypes(CustomConverter.class),
                UnremovableBeanBuildItem.beanTypes(DebeziumHeartbeatFactory.class),
                UnremovableBeanBuildItem.beanTypes(SchemaHistory.class),
                UnremovableBeanBuildItem.beanTypes(SourceInfoStructMaker.class),
                UnremovableBeanBuildItem.beanTypes(TransactionMetadataFactory.class),
                UnremovableBeanBuildItem.beanTypes(TableMappingStorage.class));
    }

    /**
     * Keeps the {@code CommitParticipant} beans, which the engine gets from the CDI container, and checks them at build time: an
     * engine accepts at most one transactional participant, so the build fails when two beans of the same engine are transactional.
     * The engine would reject them at start, after the application was built.
     */
    @BuildStep
    public List<UnremovableBeanBuildItem> commitParticipants(BeanDiscoveryFinishedBuildItem beans) {
        List<BeanInfo> participants = beans.beanStream()
                .withBeanType(DebeziumDotNames.COMMIT_PARTICIPANT)
                .collect();

        participants.stream()
                .filter(bean -> hasType(bean, DebeziumDotNames.TRANSACTIONAL_COMMIT_PARTICIPANT))
                .collect(Collectors.groupingBy(EngineProcessor::commitParticipantEngine, TreeMap::new,
                        Collectors.mapping(bean -> bean.getImplClazz().name().toString(), Collectors.toList())))
                .forEach((engine, classes) -> {
                    if (classes.size() > 1) {
                        throw new IllegalArgumentException("Found " + classes.size() + " transactional commit participants for the engine '"
                                + engine + "' but only one is allowed: " + String.join(", ", classes));
                    }
                });

        return List.of(UnremovableBeanBuildItem.beanTypes(DebeziumEngine.CommitParticipant.class));
    }

    private static boolean hasType(BeanInfo bean, DotName type) {
        return bean.getTypes().stream().anyMatch(beanType -> beanType.name().equals(type));
    }

    private static String commitParticipantEngine(BeanInfo bean) {
        return bean.getQualifier(DotName.createSimple(Engine.class.getName()))
                .map(engine -> engine.value().asString())
                .orElse(EngineManifest.DEFAULT.id());
    }

    private Optional<String> extractSourceConnector(Path path) {
        try (FileSystem fs = FileSystems.newFileSystem(path, (ClassLoader) null)) {
            Path serviceFile = fs.getPath("META-INF/services/org.apache.kafka.connect.source.SourceConnector");
            if (Files.exists(serviceFile)) {
                return Files
                        .readAllLines(serviceFile)
                        .stream()
                        .findAny();
            }
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
        return Optional.empty();
    }
}
