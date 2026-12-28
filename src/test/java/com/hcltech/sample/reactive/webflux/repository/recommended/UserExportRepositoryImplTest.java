package com.hcltech.sample.reactive.webflux.repository.recommended;

import com.hcltech.sample.reactive.webflux.exception.RepositoryException;
import com.hcltech.sample.reactive.webflux.model.User;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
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
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.mockito.Mockito.doThrow;

@ExtendWith(MockitoExtension.class)
class UserExportRepositoryImplTest {
    private final Scheduler scheduler = Schedulers.newSingle("UserExportRepositoryImplTest");
    @Mock
    private DataSource dataSource;
    private UserExportRepositoryImpl userExportRepository;

    @BeforeEach
    void setup() {
        userExportRepository = new UserExportRepositoryImpl(dataSource, scheduler, 100);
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
        arrangeResultSetStubs(mockResultSet, tenantId, 2); // Simulate 2 users found

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users).expectNextCount(2).verifyComplete();
    }

    @Test
    void shouldReturnEmptyWhenNoUsersFound() throws Exception {
        long tenantId = 1L;
        Connection mockConnection = Mockito.mock(Connection.class);
        PreparedStatement mockPreparedStatement = Mockito.mock(PreparedStatement.class);
        ResultSet mockResultSet = Mockito.mock(ResultSet.class);

        Mockito.when(dataSource.getConnection()).thenReturn(mockConnection);
        Mockito.when(mockConnection.prepareStatement(Mockito.anyString())).thenReturn(mockPreparedStatement);
        Mockito.when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        Mockito.when(mockResultSet.next()).thenReturn(false); // Simulate no users found

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users, 2).expectNextCount(0).verifyComplete();
    }

    @Test
    void shouldNotOverFetchUsers() throws Exception {
        long tenantId = 1L;
        AtomicInteger fetchCounter = new AtomicInteger(0);
        Connection mockConnection = Mockito.mock(Connection.class);
        PreparedStatement mockPreparedStatement = Mockito.mock(PreparedStatement.class);
        ResultSet mockResultSet = Mockito.mock(ResultSet.class);

        Mockito.when(dataSource.getConnection()).thenReturn(mockConnection);
        Mockito.when(mockConnection.prepareStatement(Mockito.anyString())).thenReturn(mockPreparedStatement);
        Mockito.when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        arrangeResultSetStubs(mockResultSet, tenantId, 10, fetchCounter); // Simulate 10 users found

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users, 2)
                .expectNextCount(2)
                .thenRequest(5)
                .expectNextCount(5)
                .thenAwait(Duration.ofMillis(500))
                .thenCancel()
                .verify();
        Assertions.assertEquals(7, fetchCounter.get(), "Should not fetch more users than requested");
    }

    @Test
    void shouldThrowExceptionWhenFailToGetConnection() throws Exception {
        long tenantId = 1L;
        doThrow(new SQLException("Failed to get connection")).when(dataSource).getConnection();

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);
        StepVerifier.create(users)
                .expectErrorMatches(throwable -> throwable instanceof RepositoryException &&
                        throwable.getMessage().equals("Error opening UserCursor"))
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
        doThrow(new SQLException("Failed to close ResultSet")).when(mockResultSet).close();

        Flux<User> users = userExportRepository.findAllByTenantId(tenantId);

        StepVerifier.create(users).expectNextCount(0)
                .verifyComplete();
    }

    void arrangeResultSetStubs(ResultSet rs, long tenantId, int numberOfUsers) throws Exception {
        arrangeResultSetStubs(rs, tenantId, numberOfUsers, null);
    }

    void arrangeResultSetStubs(ResultSet rs, long tenantId, int numberOfUsers, AtomicInteger fetchCounter) throws Exception {
        Mockito.when(rs.next()).thenReturn(true, Stream.concat(IntStream.range(1, numberOfUsers).mapToObj(i -> true), Stream.of(false)).toArray(Boolean[]::new));
        Mockito.when(rs.getLong("id")).thenReturn(1L, LongStream.range(2, numberOfUsers + 1).mapToObj(i -> i).toArray(Long[]::new));
        Mockito.when(rs.getLong("tenant_id")).thenAnswer(invocation -> {
            if (fetchCounter != null) fetchCounter.incrementAndGet();
            return tenantId;
        });
        Mockito.when(rs.getString("username")).thenReturn("user1", IntStream.range(2, numberOfUsers + 1).mapToObj(i -> "user" + i).toArray(String[]::new));
        Mockito.when(rs.getString("email")).thenReturn("user1@example.com", IntStream.range(2, numberOfUsers + 1).mapToObj(i -> "user" + i + "@example.com").toArray(String[]::new));
        Mockito.when(rs.getTimestamp("created_at")).thenReturn(Timestamp.from(Instant.now()));
        Mockito.when(rs.getTimestamp("updated_at")).thenReturn(Timestamp.from(Instant.now()));
    }
}
