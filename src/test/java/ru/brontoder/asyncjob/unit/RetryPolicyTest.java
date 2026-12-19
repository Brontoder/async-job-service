package ru.brontoder.asyncjob.unit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import ru.brontoder.asyncjob.exception.PermanentTaskException;
import ru.brontoder.asyncjob.exception.TransientTaskException;
import ru.brontoder.asyncjob.service.RetryPolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryPolicyTest {

    // 3 попытки, база 1 секунда, предел 60 секунд
    private final RetryPolicy policy = new RetryPolicy(3, 1, 60);

    // ---------- задержка ----------

    // attempts — число уже выполненных попыток; после первой задержка = baseSeconds.
    // Формула: base << (attempts - 1).
    @ParameterizedTest(name = "attempts={0} -> {1} c")
    @CsvSource({"1,1", "2,2", "3,4", "4,8", "5,16", "6,32"})
    void delayGrowsExponentially(int attempts, long expectedSeconds) {
        assertThat(policy.delaySeconds(attempts)).isEqualTo(expectedSeconds);
    }

    // 1 << 6 = 64 > 60, поэтому с attempts=7 упираемся в предел 60.
    @ParameterizedTest(name = "attempts={0} -> предел")
    @ValueSource(ints = {7, 10, 62, 63, 64, 1000, Integer.MAX_VALUE})
    void delayIsCapped(int attempts) {
        assertThat(policy.delaySeconds(attempts)).isEqualTo(60);
    }

    // base=3, max=100: 3, 6, 48, 96, 100
    @ParameterizedTest(name = "base=3, attempts={0} -> {1} c")
    @CsvSource({"1,3", "2,6", "5,48", "6,96", "7,100"})
    void delayUsesBaseAndCap(int attempts, long expectedSeconds) {
        RetryPolicy custom = new RetryPolicy(3, 3, 100);
        assertThat(custom.delaySeconds(attempts)).isEqualTo(expectedSeconds);
    }

    @Test
    void negativeAttemptsTreatedAsZero() {
        assertThat(policy.delaySeconds(-5)).isEqualTo(1);
    }

    @Test
    void largeBaseDoesNotOverflow() {
        RetryPolicy huge = new RetryPolicy(3, Long.MAX_VALUE / 2, Long.MAX_VALUE);
        // attempts=2: (MAX/2) << 1 = MAX - 1, ещё меньше капа MAX
        assertThat(huge.delaySeconds(2)).isEqualTo(Long.MAX_VALUE - 1);
        // attempts=40: сдвиг уходит в переполнение, защита возвращает кап MAX
        assertThat(huge.delaySeconds(40)).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void maxDelayEqualToBaseIsAllowed() {
        RetryPolicy flat = new RetryPolicy(3, 5, 5);
        assertThat(flat.delaySeconds(1)).isEqualTo(5);
    }

    // ---------- решение о повторе ----------

    @Test
    void transientErrorRetriedUntilLimit() {
        var error = new TransientTaskException("timeout", null);
        assertThat(policy.shouldRetry(error, 1)).isTrue();
        assertThat(policy.shouldRetry(error, 2)).isTrue();
        assertThat(policy.shouldRetry(error, 3)).isFalse();   // attempts == maxAttempts
        assertThat(policy.shouldRetry(error, 4)).isFalse();
    }

    @Test
    void singleAttemptPolicyNeverRetries() {
        RetryPolicy once = new RetryPolicy(1, 1, 60);
        assertThat(once.shouldRetry(new TransientTaskException("timeout", null), 1)).isFalse();
    }

    @Test
    void permanentErrorNeverRetried() {
        assertThat(policy.shouldRetry(new PermanentTaskException("bad data", null), 1)).isFalse();
    }

    @Test
    void unknownErrorNeverRetried() {
        assertThat(policy.shouldRetry(new IllegalStateException("bug"), 1)).isFalse();
    }

    // ---------- проверка настроек ----------

    @ParameterizedTest(name = "maxAttempts={0}, base={1}, maxDelay={2}")
    @CsvSource({
            "0,  1,  60",    // ни одной попытки
            "-1, 1,  60",
            "3,  0,  60",    // нулевая база
            "3,  -5, 60",
            "3,  10, 5"      // предел меньше базы
    })
    void invalidSettingsRejected(int maxAttempts, long baseSeconds, long maxDelaySeconds) {
        assertThatThrownBy(() -> new RetryPolicy(maxAttempts, baseSeconds, maxDelaySeconds))
                .isInstanceOf(IllegalArgumentException.class);
    }
}