package ru.brontoder.asyncjob.unit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import ru.brontoder.asyncjob.service.ProgressCalculator; // СВЕРИТЬ: ваш пакет

import static org.assertj.core.api.Assertions.assertThat;

class ProgressCalculationTest {

    @ParameterizedTest
    @CsvSource({
            "0,    1000, 0",
            "250,  1000, 25",
            "999,  1000, 99",     // 100 только при полном завершении
            "1000, 1000, 100",
            "5000, 1000, 100",    // не больше 100
            "-50,  1000, 0"       // не меньше 0
    })
    void percentWithinBounds(long elapsedMs, long durationMs, int expected) {
        assertThat(ProgressCalculator.percent(elapsedMs, durationMs)).isEqualTo(expected);
    }

    @Test
    void zeroDurationDoesNotDivideByZero() {
        assertThat(ProgressCalculator.percent(0, 0)).isEqualTo(100);
    }

    @Test
    void progressNeverDecreases() {
        int previous = 0;
        for (long elapsed = 0; elapsed <= 1200; elapsed += 7) {
            int current = ProgressCalculator.percent(elapsed, 1000);
            assertThat(current).isGreaterThanOrEqualTo(previous);
            previous = current;
        }
    }
}

