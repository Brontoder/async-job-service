package ru.brontoder.asyncjob.health;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

@Component("taskDatabase")
public class DatabaseHealthCheck extends AbstractHealthIndicator {

    private final DataSource dataSource;

    public DatabaseHealthCheck(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        try (Connection connection = dataSource.getConnection()) {
            if (connection.isValid(2)) {
                builder.up().withDetail("database", "PostgreSQL");
            } else {
                builder.down().withDetail("error", "connection is not valid");
            }
        } catch (SQLException e) {
            builder.down(e);
        }
    }
}