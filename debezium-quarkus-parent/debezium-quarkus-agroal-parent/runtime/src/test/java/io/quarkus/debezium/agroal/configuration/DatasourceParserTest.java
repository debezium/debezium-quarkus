/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.quarkus.debezium.agroal.configuration;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.quarkus.debezium.agroal.configuration.DatasourceParser.JdbcDatasource;

class DatasourceParserTest {

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            jdbc:db2://localhost:50000/TESTDB                                  | localhost | 50000 | TESTDB
            jdbc:db2://localhost:50000/TESTDB:currentSchema=INVENTORY;         | localhost | 50000 | TESTDB
            jdbc:postgresql://localhost:5432/postgres                          | localhost | 5432  | postgres
            jdbc:mysql://localhost:3306/inventory                              | localhost | 3306  | inventory
            jdbc:mariadb://localhost:3306/inventory                            | localhost | 3306  | inventory
            # SQL Server: the database is a URL property; SqlServerEngineProducer drops database.dbname and uses database.names
            jdbc:sqlserver://localhost:1433;databaseName=testDB;encrypt=false  | localhost | 1433  | databaseName=testDB
            jdbc:oracle:thin:@localhost:1521/FREE                              | localhost | 1521  | FREE
            """)
    void shouldParseHostPortAndDatabase(String url, String host, String port, String database) {
        assertThat(new DatasourceParser(url).asString())
                .contains(new JdbcDatasource(host, port, database));
    }
}
