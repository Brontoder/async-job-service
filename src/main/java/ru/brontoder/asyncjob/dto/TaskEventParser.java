package ru.brontoder.asyncjob.dto;

import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;
import java.util.regex.Pattern;

@Component
public class TaskEventParser {

    private static final int MAX_NAME_LENGTH = 255;
    private static final Pattern CONTROL_CHARS = Pattern.compile("\\p{Cntrl}");

    private final JsonMapper mapper;

    public TaskEventParser(JsonMapper mapper) {
        this.mapper = mapper;
    }

    public TaskEventDto parse(String value) {
        if (value == null || value.isBlank()) {
            throw new InvalidTaskMessageException("пустой payload");
        }

        JsonNode root;
        try {
            root = mapper.readTree(value);
        } catch (JacksonException e) {
            throw new InvalidTaskMessageException("битый JSON", e);
        }

        if (root == null || !root.isObject()) {
            throw new InvalidTaskMessageException("payload не является JSON-объектом");
        }

        UUID eventId = parseEventId(root.path("eventId"));
        String name = parseName(root.path("name"));
        long duration = parseDuration(root.path("duration"));

        return new TaskEventDto(eventId, name, duration);
    }

    private UUID parseEventId(JsonNode node) {
        if (!node.isString()) {
            throw new InvalidTaskMessageException("eventId отсутствует или не строка");
        }
        try {
            return UUID.fromString(node.asString());
        } catch (IllegalArgumentException e) {
            throw new InvalidTaskMessageException("eventId не является UUID", e);
        }
    }

    private String parseName(JsonNode node) {
        if (!node.isString()) {
            throw new InvalidTaskMessageException("name отсутствует или не строка");
        }
        String name = node.asString();
        if (name.isBlank() || name.length() > MAX_NAME_LENGTH) {
            throw new InvalidTaskMessageException("name пустой или длиннее " + MAX_NAME_LENGTH);
        }
        if (CONTROL_CHARS.matcher(name).find()) {
            throw new InvalidTaskMessageException("name содержит управляющие символы");
        }
        return name;
    }

    private long parseDuration(JsonNode node) {
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new InvalidTaskMessageException("duration должен быть целым числом");
        }
        long duration = node.asLong();
        if (duration <= 0) {
            throw new InvalidTaskMessageException("duration должен быть больше 0");
        }
        return duration;
    }
}