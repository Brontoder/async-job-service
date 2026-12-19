package ru.brontoder.asyncjob.dto;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskEventParserTest {

    private static final String VALID_ID = "123e4567-e89b-12d3-a456-426614174000";

    private final TaskEventParser parser = new TaskEventParser(JsonMapper.builder().build());

    private static String json(String eventIdJson, String nameJson, String durationJson) {
        return "{\"eventId\":" + eventIdJson + ",\"name\":" + nameJson + ",\"duration\":" + durationJson + "}";
    }

    private static String validJson() {
        return json("\"" + VALID_ID + "\"", "\"report\"", "1000");
    }

    @Test
    void validPayloadIsParsed() {
        TaskEventDto dto = parser.parse(validJson());

        assertThat(dto.eventId()).hasToString(VALID_ID);
        assertThat(dto.name()).isEqualTo("report");
        assertThat(dto.duration()).isEqualTo(1000L);
    }

    @Test
    void nameOfMaxLengthAccepted() {
        String name = "x".repeat(255);

        assertThatCode(() -> parser.parse(json("\"" + VALID_ID + "\"", "\"" + name + "\"", "1000")))
                .doesNotThrowAnyException();
    }

    @Test
    void nameLongerThanLimitRejected() {
        String name = "x".repeat(256);

        assertThatThrownBy(() -> parser.parse(json("\"" + VALID_ID + "\"", "\"" + name + "\"", "1000")))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("name");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"\"", "\"   \"", "null", "42"})
    void blankOrNonStringNameRejected(String nameJson) {
        assertThatThrownBy(() -> parser.parse(json("\"" + VALID_ID + "\"", nameJson, "1000")))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("name");
    }

    @Test
    void controlCharactersInNameRejected() {
        String nameJson = "\"a\\u0000b\"";

        assertThatThrownBy(() -> parser.parse(json("\"" + VALID_ID + "\"", nameJson, "1000")))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("name");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1"})
    void nonPositiveDurationRejected(String durationJson) {
        assertThatThrownBy(() -> parser.parse(json("\"" + VALID_ID + "\"", "\"report\"", durationJson)))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("duration");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"10\"", "1.5", "null", "true"})
    void nonIntegerDurationRejected(String durationJson) {
        assertThatThrownBy(() -> parser.parse(json("\"" + VALID_ID + "\"", "\"report\"", durationJson)))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("duration");
    }

    @Test
    void eventIdNotUuidRejected() {
        assertThatThrownBy(() -> parser.parse(json("\"not-a-uuid\"", "\"report\"", "1000")))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("eventId");
    }

    @Test
    void eventIdNotStringRejected() {
        assertThatThrownBy(() -> parser.parse(json("42", "\"report\"", "1000")))
                .isInstanceOf(InvalidTaskMessageException.class)
                .hasMessageContaining("eventId");
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   "})
    void blankPayloadRejected(String payload) {
        assertThatThrownBy(() -> parser.parse(payload))
                .isInstanceOf(InvalidTaskMessageException.class);
    }

    @Test
    void brokenJsonRejected() {
        assertThatThrownBy(() -> parser.parse("{\"eventId\":"))
                .isInstanceOf(InvalidTaskMessageException.class);
    }

    @Test
    void nonObjectJsonRejected() {
        assertThatThrownBy(() -> parser.parse("[1,2,3]"))
                .isInstanceOf(InvalidTaskMessageException.class);
    }
}