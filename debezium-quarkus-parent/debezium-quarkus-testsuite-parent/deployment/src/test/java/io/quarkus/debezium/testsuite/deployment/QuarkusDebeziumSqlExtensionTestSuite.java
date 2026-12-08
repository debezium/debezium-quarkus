/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.quarkus.debezium.testsuite.deployment;

import org.junit.platform.suite.api.AfterSuite;
import org.junit.platform.suite.api.BeforeSuite;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;
import org.junit.platform.suite.api.SuiteDisplayName;

import io.quarkus.debezium.testsuite.deployment.suite.CapturingEventsFilterTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingEventsTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingFieldsFilterTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingFilterTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingFilterValidationTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingSchemaChangeEventsTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingSchemaChangeTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingTest;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingTest.Order;
import io.quarkus.debezium.testsuite.deployment.suite.CapturingTest.User;
import io.quarkus.debezium.testsuite.deployment.suite.CustomConverterTest;
import io.quarkus.debezium.testsuite.deployment.suite.DebeziumLifeCycleTest;
import io.quarkus.debezium.testsuite.deployment.suite.DebeziumServerTest;
import io.quarkus.debezium.testsuite.deployment.suite.EngineTopicNamingStrategyTest;
import io.quarkus.debezium.testsuite.deployment.suite.HeartbeatTest;
import io.quarkus.debezium.testsuite.deployment.suite.NotificationTest;
import io.quarkus.debezium.testsuite.deployment.suite.OffsetsCommittedEventTest;
import io.quarkus.debezium.testsuite.deployment.suite.PostProcessingTest;
import io.quarkus.debezium.testsuite.deployment.suite.ShutdownConditionBeforeTest;
import io.quarkus.debezium.testsuite.deployment.suite.ShutdownConditionCustomSerializationTest;
import io.quarkus.debezium.testsuite.deployment.suite.ShutdownConditionFailureTest;
import io.quarkus.debezium.testsuite.deployment.suite.ShutdownConditionTest;
import io.quarkus.debezium.testsuite.deployment.suite.TopicNamingStrategyTest;

/**
 *
 * Test Suite Debezium Quarkus Extension for Sql datasource
 * <p>
 * Test Suite Scenario expectations:
 *  - one source of data called `inventory`
 *  - three table: general, products, orders {@link Order} and users {@link User}
 *  - expected data:
 *      - users:
 *          | id | name | description |
 *          | 1  | giovanni | developer |
 *          | 2 | mario | developer |
 *      - orders:
 *          | key | name |
 *          | 1 | one |
 *          | 2 | two |
 *  - three destinations:
 *      - topic.inventory.orders -> mapped to {@link Order}
 *      - topic.inventory.users -> mapped to {@link User}
 *      - topic.inventory.products -> not mapped
 *  - heartbeat active with 5ms
 *  - snapshot activated at `initial`
 * <p>
 *  How to set up:
 *   - create in resource test directory a property file 'debezium-quarkus-testsuite.properties' which contains the extension configuration
 *   - define necessary resources lifecycle (like test containers) in the {@link BeforeSuite} and {@link AfterSuite} static method
 *
 */
@Suite
@SelectClasses({ CapturingTest.class, CapturingFilterTest.class, CapturingFieldsFilterTest.class, CapturingFilterValidationTest.class, DebeziumLifeCycleTest.class,
        HeartbeatTest.class,
        NotificationTest.class, PostProcessingTest.class, CustomConverterTest.class,
        CapturingEventsTest.class, CapturingEventsFilterTest.class, DebeziumServerTest.class, TopicNamingStrategyTest.class,
        EngineTopicNamingStrategyTest.class, ShutdownConditionTest.class, ShutdownConditionBeforeTest.class,
        ShutdownConditionCustomSerializationTest.class, ShutdownConditionFailureTest.class, OffsetsCommittedEventTest.class,
        CapturingSchemaChangeTest.class, CapturingSchemaChangeEventsTest.class })
@SuiteDisplayName("Sql Debezium Extensions for Quarkus Test Suite")
public interface QuarkusDebeziumSqlExtensionTestSuite {
}
