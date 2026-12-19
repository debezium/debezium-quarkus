/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.quarkus.debezium.db2.deployment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import org.jboss.logging.Logger;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.LogMessageWaitStrategy;
import org.testcontainers.images.builder.ImageFromDockerfile;

import io.debezium.connector.db2.Db2Connection;
import io.debezium.connector.db2.Db2Connector;
import io.debezium.connector.db2.Module;
import io.debezium.runtime.configuration.DebeziumEngineBuildTimeConfiguration;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.datasource.deployment.spi.DatasourceStartable;
import io.quarkus.datasource.deployment.spi.DevServicesDatasourceConfigurationHandlerBuildItem;
import io.quarkus.datasource.deployment.spi.DevServicesDatasourceContainerConfig;
import io.quarkus.datasource.deployment.spi.DevServicesDatasourceProvider;
import io.quarkus.datasource.deployment.spi.DevServicesDatasourceProviderBuildItem;
import io.quarkus.debezium.agroal.configuration.AgroalDatasourceConfiguration;
import io.quarkus.debezium.db2.runtime.DebeziumDb2CdcInstrumentationRecorder;
import io.quarkus.debezium.deployment.QuarkusEngineProcessor;
import io.quarkus.debezium.deployment.items.DebeziumConnectorBuildItem;
import io.quarkus.debezium.deployment.items.DebeziumExtensionNameBuildItem;
import io.quarkus.debezium.engine.Db2EngineProducer;
import io.quarkus.deployment.Feature;
import io.quarkus.deployment.IsNormal;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.DevServicesComposeProjectBuildItem;
import io.quarkus.deployment.builditem.DevServicesResultBuildItem;
import io.quarkus.deployment.builditem.ShutdownContextBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;
import io.quarkus.deployment.dev.devservices.DevServicesConfig;
import io.quarkus.deployment.pkg.steps.NativeOrNativeSourcesBuild;
import io.quarkus.runtime.LaunchMode;

class DebeziumDb2Processor implements QuarkusEngineProcessor<AgroalDatasourceConfiguration> {

    private static final String DB2 = Module.name();

    /**
     * How long, in seconds, the Dev Services CDC setup thread keeps registering captured tables.
     */
    private static final int CDC_REGISTRATION_TIMEOUT_SECONDS = 60;

    /**
     * Startup timeout of the DB2 Dev Service when {@code quarkus.devservices.timeout} is not set;
     * creating the database and enabling CDC takes several minutes.
     */
    private static final Duration DEFAULT_STARTUP_TIMEOUT = Duration.ofMinutes(10);

    private static final Logger LOG = Logger.getLogger(DebeziumDb2Processor.class);

    @BuildStep
    @Override
    public DebeziumExtensionNameBuildItem debeziumExtensionNameBuildItem() {
        return new DebeziumExtensionNameBuildItem(DB2);
    }

    @Override
    @BuildStep
    public DebeziumConnectorBuildItem engine() {
        return new DebeziumConnectorBuildItem(DB2, Db2EngineProducer.class, Db2Connector.class);
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    RuntimeInitializedClassBuildItem socketOptionsInitializedAtRuntime() {
        // Initialized at build time, sun.nio.ch.NioSocketImpl caches socket options that the
        // running binary no longer recognizes, so the DB2 driver cannot set TCP_KEEPIDLE and
        // fails to connect. GraalVM does the same from version 25 on (oracle/graal#6457).
        return new RuntimeInitializedClassBuildItem("sun.nio.ch.NioSocketImpl");
    }

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    @Override
    public void registerClassesThatAreLoadedThroughReflection(BuildProducer<ReflectiveClassBuildItem> reflectiveClassBuildItemBuildProducer) {
        reflectiveClassBuildItemBuildProducer.produce(ReflectiveClassBuildItem.builder(Db2Connection.class)
                .reason(getClass().getName())
                .build());
    }

    @Override
    public Class<AgroalDatasourceConfiguration> quarkusDatasourceConfiguration() {
        return AgroalDatasourceConfiguration.class;
    }

    @BuildStep
    DevServicesDatasourceConfigurationHandlerBuildItem devDbHandler() {
        return DevServicesDatasourceConfigurationHandlerBuildItem.jdbc(DatabaseKind.DB2);
    }

    @BuildStep(onlyIfNot = IsNormal.class, onlyIf = DevServicesConfig.Enabled.class)
    void devservices(BuildProducer<DevServicesDatasourceProviderBuildItem> devServicesProducer, DebeziumEngineBuildTimeConfiguration debeziumEngineConfiguration) {

        var db2 = debeziumEngineConfiguration.devservices().get("db2");
        var allServices = debeziumEngineConfiguration.devservices().get("*");

        if (db2 != null && !db2.enabled().orElse(true)) {
            return;
        }

        if (allServices != null && !allServices.enabled().orElse(true)) {
            return;
        }

        devServicesProducer.produce(new DevServicesDatasourceProviderBuildItem(DatabaseKind.DB2, new DevServicesDatasourceProvider() {

            @Override
            public String getFeature() {
                return Feature.JDBC_DB2.getName();
            }

            @Override
            public DatasourceStartable createDatasourceStartable(Optional<String> username, Optional<String> password, String datasourceName,
                                                                 DevServicesDatasourceContainerConfig containerConfig, LaunchMode launchMode,
                                                                 boolean useSharedNetwork, Optional<Duration> startupTimeout) {

                String effectiveUsername = containerConfig.getUsername().orElse(username.orElse(DebeziumDb2Container.USER));
                String effectivePassword = containerConfig.getPassword().orElse(password.orElse(DebeziumDb2Container.PASSWORD));
                String effectiveDbName = containerConfig.getDbName().orElse(DataSourceUtil.isDefault(datasourceName) ? DebeziumDb2Container.DATABASE : datasourceName);

                warnAboutIgnoredSettings(containerConfig, useSharedNetwork);

                return new DebeziumDb2Container(effectiveUsername, effectivePassword, effectiveDbName,
                        containerConfig.getFixedExposedPort(), startupTimeout.orElse(DEFAULT_STARTUP_TIMEOUT));
            }

            @Override
            public Optional<RunningDevServicesDatasource> findRunningComposeDatasource(LaunchMode launchMode, boolean useSharedNetwork,
                                                                                       DevServicesDatasourceContainerConfig containerConfig,
                                                                                       DevServicesComposeProjectBuildItem composeProjectBuildItem) {
                return Optional.empty();
            }
        }));
    }

    @BuildStep(onlyIfNot = IsNormal.class, onlyIf = DevServicesConfig.Enabled.class)
    @Record(ExecutionTime.RUNTIME_INIT)
    void recordCdcSetup(DebeziumDb2CdcInstrumentationRecorder recorder, List<DevServicesResultBuildItem> devServices,
                        ShutdownContextBuildItem shutdownContext) {
        boolean db2DevServiceForDefaultDatasource = devServices.stream()
                .anyMatch(devService -> devService.isStartable()
                        && Feature.JDBC_DB2.getName().equals(devService.getName())
                        && DataSourceUtil.isDefault(devService.getServiceName()));
        if (db2DevServiceForDefaultDatasource) {
            recorder.setupCdcRegistration(CDC_REGISTRATION_TIMEOUT_SECONDS, shutdownContext);
        }
    }

    /**
     * The Dev Service builds its image from the bundled {@code db2-cdc-docker} Dockerfile and relies on that
     * image's entrypoint and environment, so these Dev Services settings cannot be applied.
     */
    private static void warnAboutIgnoredSettings(DevServicesDatasourceContainerConfig containerConfig, boolean useSharedNetwork) {
        List<String> ignored = new ArrayList<>();
        containerConfig.getImageName().ifPresent(name -> ignored.add("image-name"));
        if (!containerConfig.getContainerEnv().isEmpty()) {
            ignored.add("container-env");
        }
        if (!containerConfig.getAdditionalJdbcUrlProperties().isEmpty()) {
            ignored.add("additional-jdbc-url-properties");
        }
        containerConfig.getCommand().ifPresent(command -> ignored.add("command"));
        if (useSharedNetwork) {
            ignored.add("shared network");
        }
        if (!ignored.isEmpty()) {
            LOG.warnf("The Debezium DB2 Dev Service builds its own CDC-enabled image and ignores these Dev Services settings: %s",
                    String.join(", ", ignored));
        }
    }

    private static class DebeziumDb2Container extends GenericContainer<DebeziumDb2Container> implements DatasourceStartable {

        public static final String USER = "db2inst1";
        public static final String PASSWORD = "dbz";
        public static final String DATABASE = "TESTDB";
        public static final int DB2_PORT = 50000;

        private final String username;
        private final String password;
        private final String database;

        private DebeziumDb2Container(String username, String password, String database, OptionalInt fixedExposedPort, Duration startupTimeout) {
            super(new ImageFromDockerfile("debezium-db2-cdc", false)
                    .withFileFromClasspath("Dockerfile", "db2-cdc-docker/Dockerfile")
                    .withFileFromClasspath("asncdc.c", "db2-cdc-docker/asncdc.c")
                    .withFileFromClasspath("asncdc_UDF.sql", "db2-cdc-docker/asncdc_UDF.sql")
                    .withFileFromClasspath("asncdcaddremove.sql", "db2-cdc-docker/asncdcaddremove.sql")
                    .withFileFromClasspath("asncdctables.sql", "db2-cdc-docker/asncdctables.sql")
                    .withFileFromClasspath("cdcsetup.sh", "db2-cdc-docker/cdcsetup.sh")
                    .withFileFromClasspath("dbsetup.sh", "db2-cdc-docker/dbsetup.sh"));
            this.username = username;
            this.password = password;
            this.database = database;

            withPrivilegedMode(true);
            withExposedPorts(DB2_PORT);
            fixedExposedPort.ifPresent(port -> addFixedExposedPort(port, DB2_PORT));
            withEnv(Map.of("LICENSE", "accept", "DBNAME", database, "DB2INSTANCE", USER, "DB2INST1_PASSWORD", password, "ARCHIVE_LOGS", "true", "AUTOCONFIG", "false"));
            waitingFor(new LogMessageWaitStrategy().withRegEx(".*CDC setup completed successfully.*\\n").withStartupTimeout(startupTimeout));
        }

        @Override
        public String getConnectionInfo() {
            return getEffectiveJdbcUrl();
        }

        @Override
        public String getEffectiveJdbcUrl() {
            return "jdbc:db2://" + getHost() + ":" + getMappedPort(DB2_PORT) + "/" + database;
        }

        @Override
        public String getReactiveUrl() {
            return getEffectiveJdbcUrl().replaceFirst("jdbc:", "vertx-reactive:");
        }

        @Override
        public String getUsername() {
            return username;
        }

        @Override
        public String getPassword() {
            return password;
        }

        @Override
        public void close() {
            stop();
        }
    }
}
