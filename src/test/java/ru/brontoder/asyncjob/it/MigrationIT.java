package ru.brontoder.asyncjob.it;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MigrationIT extends AbstractIntegrationTest {

    // Отдельная схема в той же БД: обновление V2 -> V3 проверяется, не трогая основную таблицу tasks.
    private static final String UPGRADE_SCHEMA = "migration_upgrade";

    @Autowired
    private DataSource dataSource;

    // СВЕРИТЬ: свойство spring.jpa.hibernate.ddl-auto задано в application.yml
    @Value("${spring.jpa.hibernate.ddl-auto:}")
    private String ddlAuto;

    @BeforeEach
    @AfterEach
    void dropUpgradeSchema() {
        jdbc.sql("DROP SCHEMA IF EXISTS " + UPGRADE_SCHEMA + " CASCADE").update();
    }

    // ---------- 1. Чистая БД: применены все миграции, версии идут подряд ----------

    @Test
    void allMigrationsAppliedOnCleanDatabaseInOrder() {
        List<String> versions = jdbc.sql("""
                        SELECT version FROM flyway_schema_history
                         WHERE version IS NOT NULL
                         ORDER BY installed_rank
                        """)
                .query(String.class)
                .list();
        int failed = jdbc.sql("SELECT count(*) FROM flyway_schema_history WHERE NOT success")
                .query(Integer.class)
                .single();

        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= versions.size(); i++) {
            expected.add(String.valueOf(i));
        }

        assertThat(failed).isZero();
        assertThat(versions).hasSizeGreaterThanOrEqualTo(3);
        // 1, 2, 3, ... без пропусков и в порядке применения
        assertThat(versions).containsExactlyElementsOf(expected);
    }

    // ---------- 2. Обновление: строка, созданная на V2, переживает V3 ----------

    @Test
    void upgradeFromV2ToV3KeepsExistingRow() {
        Flyway toV2 = flyway("2");
        toV2.migrate();
        assertThat(toV2.info().current().getVersion().getVersion()).isEqualTo("2");

        // На V2 колонки attempts ещё нет
        assertThat(columnExists("attempts")).isFalse();

        jdbc.sql("""
                        INSERT INTO migration_upgrade.tasks (event_id, name, duration, content_hash)
                        VALUES (gen_random_uuid(), 'old-row', 1000, :hash)
                        """)
                .param("hash", "a".repeat(64))
                .update();

        Flyway toV3 = flyway("3");
        toV3.migrate();
        assertThat(toV3.info().current().getVersion().getVersion()).isEqualTo("3");

        Map<String, Object> row = jdbc.sql("SELECT * FROM migration_upgrade.tasks")
                .query()
                .singleRow();
        assertThat(row.get("name")).isEqualTo("old-row");
        assertThat(row.get("status")).isEqualTo("NEW");
        assertThat(((Number) row.get("attempts")).intValue()).isZero();
        assertThat(row.get("lease_until")).isNull();
        assertThat(row.get("next_retry_at")).isNull();
        assertThat(row.get("last_error")).isNull();
    }

    // ---------- 3. Соответствие JPA-схеме ----------
    // Контекст поднялся с ddl-auto = validate, значит сущности совпадают со схемой после миграций.

    @Test
    void contextStartsWithSchemaValidation() {
        assertThat(ddlAuto).isEqualTo("validate");
    }

    // ---------- 4. Ограничение tasks_lease_state ----------

    @Test
    void inProgressWithoutLeaseIsRejected() {
        // execution_id и started_at заполнены, чтобы сработало именно tasks_lease_state,
        // а не tasks_running_state из V1.
        assertThatThrownBy(() -> jdbc.sql("""
                        INSERT INTO tasks (event_id, name, duration, content_hash, status,
                                           execution_id, started_at, attempts)
                        VALUES (gen_random_uuid(), 'no-lease', 1000, :hash, 'IN_PROGRESS',
                                gen_random_uuid(), now(), 1)
                        """)
                .param("hash", "b".repeat(64))
                .update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("tasks_lease_state");
    }

    // ---------- вспомогательные методы ----------

    // Flyway создаёт схему сам и применяет миграции в ней (search_path переключается на неё).
    private Flyway flyway(String target) {
        return Flyway.configure()
                .dataSource(dataSource)
                .schemas(UPGRADE_SCHEMA)
                .locations("classpath:db/migration")
                .target(target)
                .load();
    }

    private boolean columnExists(String column) {
        return jdbc.sql("""
                        SELECT count(*) FROM information_schema.columns
                         WHERE table_schema = :schema AND table_name = 'tasks' AND column_name = :column
                        """)
                .param("schema", UPGRADE_SCHEMA)
                .param("column", column)
                .query(Integer.class)
                .single() == 1;
    }
}
