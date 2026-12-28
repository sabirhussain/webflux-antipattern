package com.hcltech.sample.reactive.webflux.repository.recommended;

import com.hcltech.sample.reactive.webflux.annotation.Recommended;
import com.hcltech.sample.reactive.webflux.exception.RepositoryException;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;

@Repository
@Recommended
@Slf4j
public class UserExportRepositoryImpl implements UserExportRepository {
    private final String FIND_ALL_BY_TENANT_ID_SQL = "SELECT id, tenant_id, username, email, created_at, updated_at FROM users WHERE tenant_id = ?";

    private final DataSource dataSource;
    private final Scheduler userExportServiceScheduler;
    private final int fetchBatchSize;

    public UserExportRepositoryImpl(DataSource dataSource, Scheduler userExportServiceScheduler,
                                    @Value("${app.jdbc.fetch-size:1000}") int fetchBatchSize) { // adjust default fetch size as per your requirement.
        this.dataSource = dataSource;
        this.userExportServiceScheduler = userExportServiceScheduler;
        this.fetchBatchSize = fetchBatchSize;
    }

    private static void close(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception e) {
                log.warn(e.getLocalizedMessage());
            }
        }
    }

    @Override
    public Flux<User> findAllByTenantId(long tenantId) {
        return Flux.usingWhen(
                openUserCursor(tenantId),
                cursor -> Flux.<User>generate(sink -> {
                    try {
                        if (!cursor.next()) {
                            sink.complete();
                            return;
                        }

                        sink.next(toUser(cursor.current()));
                    } catch (SQLException ex) {
                        sink.error(new RepositoryException("Error mapping ResultSet to User", ex));
                    }
                }),
                UserCursor::releaseResources
        ).subscribeOn(userExportServiceScheduler);
    }

    private Mono<UserCursor> openUserCursor(long tenantId) {
        return Mono.fromSupplier(() -> {
            Connection conn = null;
            PreparedStatement ps = null;
            ResultSet rs = null;

            try {
                conn = dataSource.getConnection();
                ps = conn.prepareStatement(FIND_ALL_BY_TENANT_ID_SQL);
                ps.setLong(1, tenantId);
                /**
                 * CAUTION: Fetch size is a JDBC driver hint and its behavior varies by database. Some drivers use it for cursor-based fetching,
                 * while others may ignore it or require additional configuration. This demo uses H2 and focuses on demonstrating Reactor backpressure
                 * and cancellation behavior rather than database-specific streaming optimizations.
                 */
                ps.setFetchSize(fetchBatchSize);
                rs = ps.executeQuery();
                return new UserCursor(conn, ps, rs);
            } catch (SQLException ex) {
                throw new RepositoryException("Error opening UserCursor", ex);
            } finally {
                // close if initialization failed.
                if (rs == null) {
                    close(ps);
                    close(conn);
                }
            }
        });
    }

    private User toUser(ResultSet rs) throws SQLException {
        User user = new User();
        user.setId(rs.getLong("id"));
        user.setTenantId(rs.getLong("tenant_id"));
        user.setUsername(rs.getString("username"));
        user.setEmail(rs.getString("email"));
        user.setCreatedAt(toInstant(rs, "created_at"));
        user.setUpdatedAt(toInstant(rs, "updated_at"));
        return user;
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        if (rs.getTimestamp(column) == null) {
            return null;
        }

        return rs.getTimestamp(column).toInstant();
    }

    private record UserCursor(Connection conn, PreparedStatement ps, ResultSet rs) {
        boolean next() throws SQLException {
            if (rs == null) {
                return false;
            }

            return rs.next();
        }

        ResultSet current() {
            if (rs == null) {
                throw new IllegalStateException("ResultSet is null. Ensure that 'next()' has been called and returned true before accessing the record.");
            }

            return rs;
        }

        Mono<Void> releaseResources() {
            return Mono.fromRunnable(() -> {
                log.info("Within Recommended UserExportRepositoryImpl.UserCursor.releaseResources() - closing JDBC resources");
                UserExportRepositoryImpl.close(rs);
                UserExportRepositoryImpl.close(ps);
                UserExportRepositoryImpl.close(conn);
            });
        }
    }
}
