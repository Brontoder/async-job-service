package ru.brontoder.asyncjob.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultMatcher;
import org.springframework.transaction.CannotCreateTransactionException;
import ru.brontoder.asyncjob.service.TaskQueryService;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;
import ru.brontoder.asyncjob.support.TaskFixtures;

import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

// НЕ ЗАПУСКАЛСЯ: TaskQueryService и TaskResponseDTO я не видела, компиляция и прогон не проверялись.
// СВЕРИТЬ: пакет @AutoConfigureMockMvc в Boot 4 (если не компилируется, взять импорт, который предложит IDEA).
@AutoConfigureMockMvc
class TaskApiIT extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    // Шпион: по умолчанию работает настоящий сервис, в тестах 503 и 500 метод подменяется.
    @MockitoSpyBean
    private TaskQueryService taskQueryService;

    // ---------- 200 ----------

    // СВЕРИТЬ: имена полей id и status в TaskResponseDTO
    @Test
    void completedTaskReturns200WithoutInternalFields() throws Exception {
        long id = insertCompleted("done");

        mockMvc.perform(get("/api/tasks/{id}", id))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.executionId").doesNotExist())
                .andExpect(jsonPath("$.version").doesNotExist());
    }

    @Test
    void failedTaskReturns200WithoutInternalFields() throws Exception {
        long id = TaskFixtures.insertFailed(jdbc, "broken", 1000, "boom");

        mockMvc.perform(get("/api/tasks/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.executionId").doesNotExist())
                .andExpect(jsonPath("$.version").doesNotExist());
    }

    // ---------- 404, 400, 405 ----------

    @Test
    void unknownIdReturns404() throws Exception {
        mockMvc.perform(get("/api/tasks/{id}", 999_999))
                .andExpect(status().isNotFound())
                .andExpect(errorBody())
                .andExpect(jsonPath("$.code").value("TASK_NOT_FOUND"));
    }

    // Код ошибки не проверяется: для 0 и -1 он зависит от того, какая валидация сработает
    // (INVALID_ARGUMENT или VALIDATION_ERROR).
    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "abc"})
    void invalidIdReturns400(String rawId) throws Exception {
        mockMvc.perform(get("/api/tasks/{id}", rawId))
                .andExpect(status().isBadRequest())
                .andExpect(errorBody());
    }

    @Test
    void unsupportedMethodReturns405WithAllowHeader() throws Exception {
        mockMvc.perform(delete("/api/tasks/{id}", 1))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", containsString("GET")))
                .andExpect(errorBody())
                .andExpect(jsonPath("$.code").value("HTTP_405"));
    }

    // ---------- POST /retry: 409 и 200 ----------

    @Test
    void retryOfNotFailedTaskReturns409() throws Exception {
        long id = TaskFixtures.insertNew(jdbc, "fresh", 1000);

        mockMvc.perform(post("/api/tasks/{id}/retry", id))
                .andExpect(status().isConflict())
                .andExpect(errorBody())
                .andExpect(jsonPath("$.code").value("TASK_NOT_FAILED"));
    }

    @Test
    void retryOfFailedTaskReturns200AndStatusNew() throws Exception {
        long id = TaskFixtures.insertFailed(jdbc, "broken", 1000, "boom");

        // Воркеры в тестовом профиле отключены, поэтому задача остаётся в NEW.
        mockMvc.perform(post("/api/tasks/{id}/retry", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("NEW"));
    }

    // ---------- 503 и 500 ----------

    // СВЕРИТЬ: findById принимает Long или long
    @Test
    void databaseUnavailableReturns503() throws Exception {
        doThrow(new CannotCreateTransactionException("db down (тест)"))
                .when(taskQueryService).findById(anyLong());

        mockMvc.perform(get("/api/tasks/{id}", 1))
                .andExpect(status().isServiceUnavailable())
                .andExpect(errorBody())
                .andExpect(jsonPath("$.code").value("SERVICE_UNAVAILABLE"))
                .andExpect(content().string(not(containsString("db down"))));
    }

    @Test
    void unexpectedErrorReturns500WithoutStackTrace() throws Exception {
        doThrow(new RuntimeException("secret-internal-detail"))
                .when(taskQueryService).findById(anyLong());

        mockMvc.perform(get("/api/tasks/{id}", 1))
                .andExpect(status().isInternalServerError())
                .andExpect(errorBody())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(content().string(not(containsString("secret-internal-detail"))))
                .andExpect(content().string(not(containsString("RuntimeException"))))
                .andExpect(content().string(not(containsString("ru.brontoder"))));
    }

    // ---------- OpenAPI ----------

    @Test
    void openApiDescribesTaskEndpointAndItsStatusCodes() throws Exception {
        String responses = "$.paths['/api/tasks/{id}'].get.responses";

        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/tasks/{id}']").exists())
                .andExpect(jsonPath(responses + "['200']").exists())
                .andExpect(jsonPath(responses + "['400']").exists())
                .andExpect(jsonPath(responses + "['404']").exists())
                .andExpect(jsonPath(responses + "['500']").exists())
                .andExpect(jsonPath(responses + "['503']").exists());
    }

    // ---------- вспомогательные методы ----------

    /** Формат ошибки всегда один: JSON ровно с двумя строковыми полями, code и message. */
    private static ResultMatcher errorBody() {
        // ResultMatcher.matchAll в Spring 7 удалён, поэтому проверки вызываются по очереди.
        return result -> {
            content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON).match(result);
            jsonPath("$.*", hasSize(2)).match(result);
            jsonPath("$.code").isString().match(result);
            jsonPath("$.message").isString().match(result);
        };
    }

    // В TaskFixtures нет метода для COMPLETED, поэтому вставка здесь.
    private long insertCompleted(String name) {
        return jdbc.sql("""
                        INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, result,
                                           created_at, started_at, finished_at, attempts, version)
                        VALUES (:eventId, :name, 1000, :hash, 'COMPLETED', 100, 'ok',
                                now(), now(), now(), 1, 0)
                        RETURNING id
                        """)
                .param("eventId", UUID.randomUUID())
                .param("name", name)
                .param("hash", UUID.randomUUID().toString().replace("-", "")
                        + UUID.randomUUID().toString().replace("-", ""))
                .query(Long.class)
                .single();
    }
}
