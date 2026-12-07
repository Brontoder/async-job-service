package ru.brontoder.asyncjob.model;

import java.util.UUID;

public record TaskRun(long id, UUID executionId, String name, long duration, int attempts) {
}