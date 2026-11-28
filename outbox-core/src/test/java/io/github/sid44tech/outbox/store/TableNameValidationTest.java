package io.github.sid44tech.outbox.store;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class TableNameValidationTest {

    @ParameterizedTest
    @ValueSource(strings = {"outbox_event", "OrderOutbox", "_outbox", "outbox2"})
    void acceptsPlainIdentifiers(String name) {
        assertThat(JdbcOutboxRepository.requireValidTableName(name)).isEqualTo(name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "2outbox", "public.outbox", "outbox event", "outbox;drop table orders",
            "\"outbox\"", "a_very_long_table_name_that_goes_on_and_on_and_on_and_on"})
    void rejectsAnythingElse(String name) {
        assertThatIllegalArgumentException().isThrownBy(() -> JdbcOutboxRepository.requireValidTableName(name));
    }
}
