package com.pgaharwar.rtb.api;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import tools.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy;

@RestControllerAdvice
public class ApiExceptionHandler {
    record InvalidEvent(String error, List<String> fields) {}

    @ExceptionHandler(MethodArgumentNotValidException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    InvalidEvent invalidFields(MethodArgumentNotValidException failure) {
        var fields = failure.getBindingResult().getFieldErrors().stream()
                .map(error -> error.getField().equals("timingValid") ? "duration_ms"
                        : SnakeCaseStrategy.INSTANCE.translate(error.getField()))
                .distinct().sorted().toList();
        return new InvalidEvent("INVALID_EVENT", fields);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    InvalidEvent invalidJson() {
        return new InvalidEvent("INVALID_JSON_OR_FIELD_TYPE", List.of());
    }
}
