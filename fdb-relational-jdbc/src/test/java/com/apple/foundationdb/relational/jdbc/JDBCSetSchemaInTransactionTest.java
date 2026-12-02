/*
 * JDBCSetSchemaInTransactionTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.apple.foundationdb.relational.jdbc;

import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.recordlayer.RelationalKeyspaceProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that {@link java.sql.Connection#setSchema(String)} takes effect on the server: before the first statement
 * of a transaction, after it, and in autoCommit mode.
 * Note: This test is running with embedded gRPC.
 */
public class JDBCSetSchemaInTransactionTest {
    private static final String SYSDBPATH = "/" + RelationalKeyspaceProvider.SYS;
    private static final String TESTDB = "/FRL/jdbc_set_schema_test_db";
    private static final String SCHEMA_A = "schema_a";
    private static final String SCHEMA_B = "schema_b";

    @BeforeAll
    static void beforeAll() throws Exception {
        // Load driver.
        JDBCRelationalDriverTest.getDriver();
    }

    @BeforeEach
    void setup() throws SQLException {
        try (RelationalConnection connection = connect(getSysDbUri())) {
            try (RelationalStatement statement = connection.createStatement()) {
                statement.executeUpdate("Drop database if exists \"" + TESTDB + "\"");
                statement.executeUpdate("Drop schema template if exists set_schema_template");
                statement.executeUpdate("CREATE SCHEMA TEMPLATE set_schema_template " +
                        "CREATE TABLE test_table (rest_no bigint, name string, PRIMARY KEY(rest_no))");
                statement.executeUpdate("create database \"" + TESTDB + "\"");
                statement.executeUpdate("create schema \"" + TESTDB + "/" + SCHEMA_A + "\" with template set_schema_template");
                statement.executeUpdate("create schema \"" + TESTDB + "/" + SCHEMA_B + "\" with template set_schema_template");
            }
        }
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (RelationalConnection connection = connect(getSysDbUri())) {
            try (RelationalStatement statement = connection.createStatement()) {
                statement.executeUpdate("Drop database \"" + TESTDB + "\"");
            }
        }
    }

    /**
     * Control: with autoCommit on, every statement is its own request, so it runs against the client's current schema.
     */
    @Test
    void setSchemaInAutoCommitModeAppliesToNextStatement() throws SQLException {
        try (RelationalConnection connection = connect(getTestDbUri(SCHEMA_A))) {
            insertRow(connection, 100);
            connection.setSchema(SCHEMA_B);
            insertRow(connection, 200);
        }
        assertThat(readRows(SCHEMA_A)).containsExactly(100L);
        assertThat(readRows(SCHEMA_B)).containsExactly(200L);
    }

    /**
     * Control: with autoCommit off, a schema set before the first statement is used to create the server's
     * connection, so it takes effect.
     */
    @Test
    void setSchemaBeforeFirstStatementInTransactionAppliesToStatements() throws SQLException {
        try (RelationalConnection connection = connect(getTestDbUri(SCHEMA_A))) {
            connection.setAutoCommit(false);
            connection.setSchema(SCHEMA_B);
            insertRow(connection, 200);
            connection.commit();
        }
        assertThat(readRows(SCHEMA_A)).isEmpty();
        assertThat(readRows(SCHEMA_B)).containsExactly(200L);
    }

    /**
     * With autoCommit off, a schema set after the first statement should apply to the later statements of the
     * same session. The server takes the schema from the first request of the stream only.
     */
    @Test
    void setSchemaAfterFirstStatementInTransactionAppliesToLaterStatements() throws SQLException {
        try (RelationalConnection connection = connect(getTestDbUri(SCHEMA_A))) {
            connection.setAutoCommit(false);
            insertRow(connection, 100);
            connection.setSchema(SCHEMA_B);
            insertRow(connection, 200);
            connection.commit();
        }
        assertThat(readRows(SCHEMA_A)).containsExactly(100L);
        assertThat(readRows(SCHEMA_B)).containsExactly(200L);
    }

    private static RelationalConnection connect(String uri) throws SQLException {
        return DriverManager.getConnection(uri).unwrap(RelationalConnection.class);
    }

    private static void insertRow(RelationalConnection connection, long restNo) throws SQLException {
        try (RelationalStatement statement = connection.createStatement()) {
            statement.execute("INSERT INTO test_table VALUES (" + restNo + ", 'row')");
            assertThat(statement.getUpdateCount()).isEqualTo(1);
        }
    }

    /**
     * Read the committed rows of a schema through a new connection, independent of the connection under test.
     */
    private static List<Long> readRows(String schema) throws SQLException {
        List<Long> rows = new ArrayList<>();
        try (RelationalConnection connection = connect(getTestDbUri(schema))) {
            try (RelationalStatement statement = connection.createStatement()) {
                try (RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM test_table")) {
                    while (resultSet.next()) {
                        rows.add(resultSet.getLong(1));
                    }
                }
            }
        }
        return rows;
    }

    private static String getSysDbUri() {
        return "jdbc:relational://" + SYSDBPATH + "?schema=" + RelationalKeyspaceProvider.CATALOG;
    }

    private static String getTestDbUri(String schema) {
        return "jdbc:relational://" + TESTDB + "?schema=" + schema;
    }
}
