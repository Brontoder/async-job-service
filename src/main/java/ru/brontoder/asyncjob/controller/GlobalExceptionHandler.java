package ru.brontoder.asyncjob.controller;

import jakarta.validation.ConstraintViolationException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import ru.brontoder.asyncjob.dto.ErrorResponse;
import ru.brontoder.asyncjob.exception.TaskNotFailedException;
import ru.brontoder.asyncjob.exception.TaskNotFoundException;

import java.util.stream.Collectors;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(TaskNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleTaskNotFound(TaskNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(new ErrorResponse("TASK_NOT_FOUND", ex.getMessage()));
    }

    @ExceptionHandler({ConstraintViolationException.class, MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ErrorResponse> handleInvalidId(Exception ex) {
        return ResponseEntity.badRequest()
                .body(new ErrorResponse("INVALID_ARGUMENT",
                        "ID задачи должен быть положительным целым числом"));
    }

    // Встроенная валидация параметров Spring 6.1+ без @Validated на классе
    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ErrorResponse> handleMethodValidation(HandlerMethodValidationException ex) {
        return ResponseEntity.badRequest()
                .body(new ErrorResponse("VALIDATION_ERROR", "Некорректные параметры запроса"));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> handleInvalidBody(MethodArgumentNotValidException ex) {
        String message = ex.getBindingResult().getFieldErrors().stream()
                .map(error -> error.getField() + ": " + error.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ResponseEntity.badRequest()
                .body(new ErrorResponse("VALIDATION_ERROR", message));
    }

    @ExceptionHandler({DataAccessResourceFailureException.class, CannotCreateTransactionException.class})
    public ResponseEntity<ErrorResponse> handleDatabaseUnavailable(Exception ex) {
        log.error("База данных недоступна при обработке REST-запроса", ex);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(new ErrorResponse("SERVICE_UNAVAILABLE", "Сервис временно недоступен"));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleUnexpected(Exception ex) {
        // Стандартные ошибки Spring MVC (405, 415, 404 для неизвестного пути) сохраняют свой статус
        if (ex instanceof org.springframework.web.ErrorResponse httpError) {
            HttpStatusCode status = httpError.getStatusCode();
            String message = status.is4xxClientError()
                    ? "Некорректный HTTP-запрос"
                    : "Внутренняя ошибка сервиса";
            if (status.is5xxServerError()) {
                log.error("Ошибка HTTP-обработки", ex);
            }
            return ResponseEntity.status(status)
                    .headers(httpError.getHeaders())
                    .body(new ErrorResponse("HTTP_" + status.value(), message));
        }
        log.error("Неожиданная ошибка REST-запроса", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new ErrorResponse("INTERNAL_ERROR", "Внутренняя ошибка сервиса"));
    }

    @ExceptionHandler(TaskNotFailedException.class)
    public ResponseEntity<ErrorResponse> handleTaskNotFailed(TaskNotFailedException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ErrorResponse("TASK_NOT_FAILED", ex.getMessage()));
    }
}