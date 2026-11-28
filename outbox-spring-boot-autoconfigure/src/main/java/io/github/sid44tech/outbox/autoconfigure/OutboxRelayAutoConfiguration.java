package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.relay.ExponentialBackoff;
import io.github.sid44tech.outbox.relay.OutboxRelay;
import io.github.sid44tech.outbox.relay.OutboxRelayScheduler;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.store.OutboxRepository;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Clock;

/**
 * Sets up the read side of the outbox: the relay that polls the table and the
 * background scheduler that drives it.
 * <p>
 * Needs an {@link OutboxMessageSender}. The broker-specific auto-configurations run
 * before this one and contribute a sender based on what is on the classpath; an
 * application can also define its own sender bean.
 */
@AutoConfiguration(after = OutboxAutoConfiguration.class)
@ConditionalOnBean({OutboxRepository.class, OutboxMessageSender.class})
@ConditionalOnSingleCandidate(PlatformTransactionManager.class)
@ConditionalOnProperty(prefix = "outbox.relay", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxRelayAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public OutboxRelay outboxRelay(OutboxRepository outboxRepository, OutboxMessageSender outboxMessageSender,
                                   PlatformTransactionManager transactionManager, OutboxProperties properties) {
        OutboxProperties.Relay relay = properties.getRelay();
        OutboxProperties.Backoff backoff = relay.getBackoff();
        return new OutboxRelay(outboxRepository, outboxMessageSender, transactionManager, relay.getBatchSize(),
                relay.getMaxAttempts(),
                new ExponentialBackoff(backoff.getInitialDelay(), backoff.getMultiplier(), backoff.getMaxDelay()),
                Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxRelayScheduler outboxRelayScheduler(OutboxRelay outboxRelay, OutboxProperties properties) {
        return new OutboxRelayScheduler(outboxRelay, properties.getRelay().getPollInterval());
    }
}
