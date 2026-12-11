package com.hcltech.sample.reactive.webflux.repository.antipattern;

import com.hcltech.sample.reactive.webflux.model.User;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;

@ExtendWith(MockitoExtension.class)
class UserExportRepositoryImplTest {
    private final Scheduler scheduler = Schedulers.newSingle("UserExportRepositoryImplTest");
    @Mock
    private DataSource dataSource;
    private UserExportRepositoryImpl userExportRepository;

    @BeforeEach
    void setup() {
        userExportRepository = new UserExportRepositoryImpl(dataSource, scheduler);
    }

    @AfterEach
    void tearDown() {
        scheduler.dispose();
    }

    @Test
    void shouldReturnUsersWhenFound() throws Exception {
        long tenantId = 1L;
        Connection mockConnection = Mockito.mock(Connection.class);
        PreparedStatement mockPreparedStatement = Mockito.mock(PreparedStatement.class);
        ResultSet mockResultSet = Mockito.mock(ResultSet.class);

        Mockito.when(dataSource.getConnection()).thenReturn(mockConnection);
        Mockito.when(mockConnection.prepareStatement(Mockito.anyString())).thenReturn(mockPreparedStatement);
        Mockito.when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        Mockito.when(mockResultSet.next()).thenReturn(true, true, false); // Simulate two users found
        Mockito.when(mockResultSet.getLong("id")).thenReturn(1L, 2L);
        Mockito.when(mockResultSet.getLong("tenant_id")).thenReturn(tenantId, tenantId);
        Mockito.when(mockResultSet.getString("username")).thenReturn("user1", "user2");
        Mockito.when(mockResultSet.getString("email")).thenReturn("user1@example.com", "user2@example.com");
        Mockito.when(mockResultSet.getTimestamp("created_at")).thenReturn(Timestamp.from(Instant.now()));
        Mockito.when(mockResultSet.getTimestamp("updated_at")).thenReturn(Timestamp.from(Instant.now()));

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users)
                .expectNextCount(2)
                .verifyComplete();
    }

    @Test
    void shouldReturnEmptyWhenNoUsersFound() throws Exception {
        long tenantId = 1L;
        Mockito.when(dataSource.getConnection()).thenReturn(Mockito.mock(Connection.class));
        Mockito.when(dataSource.getConnection().prepareStatement(Mockito.anyString())).thenReturn(Mockito.mock(PreparedStatement.class));
        Mockito.when(dataSource.getConnection().prepareStatement(Mockito.anyString()).executeQuery()).thenReturn(Mockito.mock(ResultSet.class));
        Mockito.when(dataSource.getConnection().prepareStatement(Mockito.anyString()).executeQuery().next()).thenReturn(false);

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users)
                .expectNextCount(0)
                .verifyComplete();
    }

    @Test
    void shouldThrowSQLExceptionWhenFailToGetConnection() throws Exception {
        long tenantId = 1L;
        Mockito.doThrow(new SQLException("Failed to get connection")).when(dataSource).getConnection();

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users)
                .expectErrorMatches(throwable -> throwable instanceof SQLException &&
                        throwable.getMessage().equals("Failed to get connection"))
                .verify();
    }

    @Test
    void shouldIgnoreExceptionWhileClosingConnection() throws Exception {
        long tenantId = 1L;
        Connection mockConnection = Mockito.mock(Connection.class);
        PreparedStatement mockPreparedStatement = Mockito.mock(PreparedStatement.class);
        ResultSet mockResultSet = Mockito.mock(ResultSet.class);

        Mockito.when(dataSource.getConnection()).thenReturn(mockConnection);
        Mockito.when(mockConnection.prepareStatement(Mockito.anyString())).thenReturn(mockPreparedStatement);
        Mockito.when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        Mockito.when(mockResultSet.next()).thenReturn(false);
        Mockito.doThrow(new SQLException("Failed to close Connection")).when(mockConnection).close();

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);

        StepVerifier.create(users).expectNextCount(0)
                .verifyComplete();
    }
}
