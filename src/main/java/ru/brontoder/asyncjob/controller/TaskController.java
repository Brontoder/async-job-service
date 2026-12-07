package ru.brontoder.asyncjob.controller;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.Positive;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.brontoder.asyncjob.dto.ErrorResponse;
import ru.brontoder.asyncjob.dto.TaskResponseDTO;
import ru.brontoder.asyncjob.service.ManualRetryService;
import ru.brontoder.asyncjob.service.TaskQueryService;

@RestController
@RequestMapping("/api/tasks")
@RequiredArgsConstructor
@Validated
@Tag(name = "Task API", description = "Получение состояния задач и ручной повтор")
public class TaskController {

    private final TaskQueryService taskQueryService;
    private final ManualRetryService manualRetryService;

    @GetMapping("/{id}")
    @Operation(summary = "Получить статус и результат задачи")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Задача найдена",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = TaskResponseDTO.class))),
            @ApiResponse(responseCode = "400", description = "Некорректный идентификатор",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "404", description = "Задача не найдена",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "503", description = "База данных недоступна",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "500", description = "Внутренняя ошибка сервиса",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class)))
    })
    public ResponseEntity<TaskResponseDTO> getTask(@PathVariable("id") @Positive Long id) {
        return ResponseEntity.ok(taskQueryService.findById(id));
    }

    @PostMapping("/{id}/retry")
    @Operation(summary = "Повторно поставить упавшую задачу в очередь",
            description = "Работает только для задач в статусе FAILED. Счётчик попыток сбрасывается.")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Задача возвращена в очередь",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = TaskResponseDTO.class))),
            @ApiResponse(responseCode = "400", description = "Некорректный идентификатор",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "404", description = "Задача не найдена",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "409", description = "Задача не в статусе FAILED",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "503", description = "База данных недоступна",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class))),
            @ApiResponse(responseCode = "500", description = "Внутренняя ошибка сервиса",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ErrorResponse.class)))
    })
    public ResponseEntity<TaskResponseDTO> retryTask(@PathVariable("id") @Positive Long id) {
        // Транзакция REQUIRES_NEW открывается внутри ManualRetryService, поэтому вызов идёт через другой бин
        manualRetryService.retry(id);
        return ResponseEntity.ok(taskQueryService.findById(id));
    }
}