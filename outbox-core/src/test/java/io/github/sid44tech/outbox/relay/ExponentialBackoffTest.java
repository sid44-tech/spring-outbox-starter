package io.github.sid44tech.outbox.relay;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ExponentialBackoffTest {

    private final ExponentialBackoff backoff =
            new ExponentialBackoff(Duration.ofSeconds(1), 2.0, Duration.ofMinutes(1));

    @Test
    void growsExponentially() {
        assertThat(backoff.delayFor(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(backoff.delayFor(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(backoff.delayFor(3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(backoff.delayFor(6)).isEqualTo(Duration.ofSeconds(32));
    }

    @Test
    void isCappedAtMaxDelay() {
        assertThat(backoff.delayFor(7)).isEqualTo(Duration.ofMinutes(1));
        assertThat(backoff.delayFor(1_000)).isEqualTo(Duration.ofMinutes(1));
    }

    @Test
    void rejectsInvalidSettings() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ExponentialBackoff(Duration.ZERO, 2.0, Duration.ofMinutes(1)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ExponentialBackoff(Duration.ofSeconds(1), 0.5, Duration.ofMinutes(1)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ExponentialBackoff(Duration.ofMinutes(2), 2.0, Duration.ofMinutes(1)));
    }
}
