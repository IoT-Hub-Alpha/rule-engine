package com.iothubalpha.ruleengine.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.iothubalpha.ruleengine.config.ConfigLoader;

/**
 * Manages database connection pool using HikariCP.
 *
 * Provides thread-safe access to database connections for rule fetching
 * and other database operations.
 */
public class DatabasePool {
    private static final Logger logger = LoggerFactory.getLogger(DatabasePool.class);
    private final HikariDataSource dataSource;

    public DatabasePool(ConfigLoader config) {
        HikariConfig hikariConfig = new HikariConfig();

        String jdbcUrl = String.format(
            "jdbc:postgresql://%s:%d/%s",
            config.getDbHost(),
            config.getDbPort(),
            config.getDbName()
        );

        hikariConfig.setJdbcUrl(jdbcUrl);
        hikariConfig.setUsername(config.getDbUsername());
        hikariConfig.setPassword(config.getDbPassword());
        hikariConfig.setMaximumPoolSize(config.getDbPoolSize());
        hikariConfig.setMaxLifetime(config.getDbPoolMaxLifetime());
        hikariConfig.setIdleTimeout(config.getDbPoolIdleTimeout());
        hikariConfig.setConnectionTimeout(10000);
        hikariConfig.setLeakDetectionThreshold(15000);

        this.dataSource = new HikariDataSource(hikariConfig);
        logger.info("HikariCP pool initialized: maxPoolSize={}, jdbc={}",
            config.getDbPoolSize(), jdbcUrl);
    }

    /**
     * Get a connection from the pool.
     */
    public Connection getConnection() throws SQLException {
        return dataSource.getConnection();
    }

    /**
     * Close the connection pool.
     */
    public void close() {
        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
            logger.info("Database pool closed");
        }
    }
}