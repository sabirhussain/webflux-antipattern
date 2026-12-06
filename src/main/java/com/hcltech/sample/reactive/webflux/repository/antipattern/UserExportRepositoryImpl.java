package com.hcltech.sample.reactive.webflux.repository.antipattern;

import com.hcltech.sample.reactive.webflux.annotation.AntiPattern;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Scheduler;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

@Repository
@AntiPattern
@RequiredArgsConstructor
@Slf4j
public class UserExportRepositoryImpl implements UserExportRepository {
    private static final String FIND_ALL_BY_TENANT_ID_SQL = "SELECT * FROM users WHERE tenant_id = ?";
    private final DataSource dataSource;
    private final Scheduler userExportServiceScheduler;

    @Override
    public Flux<User> findAllByTenantId(long tenantId) {
        return Flux.<User>create(sink -> {
            Connection conn = null;
            PreparedStatement ps = null;
            ResultSet rs = null;

            try {
                conn = dataSource.getConnection();
                ps = conn.prepareStatement(FIND_ALL_BY_TENANT_ID_SQL);
                ps.setLong(1, tenantId);
                rs = ps.executeQuery();

                while (!sink.isCancelled() && rs.next()) {
                    User user = new User();
                    user.setId(rs.getLong("id"));
                    user.setTenantId(rs.getLong("tenant_id"));
                    user.setUsername(rs.getString("username"));
                    user.setEmail(rs.getString("email"));
                    user.setCreatedAt(rs.getTimestamp("created_at").toInstant());
                    user.setUpdatedAt(rs.getTimestamp("updated_at").toInstant());
                    sink.next(user);
                }
                sink.complete();
            } catch (SQLException ex) {
                log.error(ex.getMessage(), ex);
                sink.error(ex);
            } finally {
                closeQuietly(rs);
                closeQuietly(ps);
                closeQuietly(conn);
            }
        }).subscribeOn(userExportServiceScheduler);
    }

    private void closeQuietly(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception ex) {
                log.warn(ex.getLocalizedMessage());
            }
        }
    }
}
