package io.github.sid44tech.outbox.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Configuration for the transactional outbox, bound from {@code outbox.*}.
 */
@ConfigurationProperties(prefix = "outbox")
public class OutboxProperties {

    /**
     * Whether to enable the outbox auto-configuration.
     */
    private boolean enabled = true;

    /**
     * Name of the outbox table.
     */
    private String tableName = "outbox_event";

    /**
     * Which broker to publish to. Only needed when more than one broker client is on
     * the classpath; otherwise the one that is present is used.
     */
    private Broker broker;

    private final Schema schema = new Schema();

    private final Relay relay = new Relay();

    private final Retention retention = new Retention();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    public Broker getBroker() {
        return broker;
    }

    public void setBroker(Broker broker) {
        this.broker = broker;
    }

    public Schema getSchema() {
        return schema;
    }

    public Relay getRelay() {
        return relay;
    }

    public Retention getRetention() {
        return retention;
    }

    public enum Broker {
        KAFKA, RABBITMQ, SQS
    }

    public static class Schema {

        /**
         * Whether to create the outbox table on startup using Flyway. Disable this if you
         * manage the table in your own migrations.
         */
        private boolean initialize = true;

        public boolean isInitialize() {
            return initialize;
        }

        public void setInitialize(boolean initialize) {
            this.initialize = initialize;
        }
    }

    public static class Relay {

        /**
         * Whether to run the relay that publishes outbox events to the broker.
         */
        private boolean enabled = true;

        /**
         * How long to wait between polls of the outbox table.
         */
        private Duration pollInterval = Duration.ofSeconds(1);

        /**
         * Maximum number of events to claim per poll.
         */
        private int batchSize = 100;

        /**
         * Number of failed attempts after which an event is marked DEAD.
         */
        private int maxAttempts = 10;

        /**
         * How long to wait for the broker to acknowledge a single message.
         */
        private Duration sendTimeout = Duration.ofSeconds(10);

        private final Backoff backoff = new Backoff();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getSendTimeout() {
            return sendTimeout;
        }

        public void setSendTimeout(Duration sendTimeout) {
            this.sendTimeout = sendTimeout;
        }

        public Backoff getBackoff() {
            return backoff;
        }
    }

    public static class Backoff {

        /**
         * Delay before the first retry of a failed event.
         */
        private Duration initialDelay = Duration.ofSeconds(1);

        /**
         * Factor the delay is multiplied by after each further failure.
         */
        private double multiplier = 2.0;

        /**
         * Upper bound for the retry delay.
         */
        private Duration maxDelay = Duration.ofMinutes(10);

        public Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }
    }

    public static class Retention {

        /**
         * Whether to periodically delete published events.
         */
        private boolean enabled = true;

        /**
         * How long to keep events after they were published.
         */
        private Duration publishedTtl = Duration.ofDays(7);

        /**
         * How often to run the cleanup.
         */
        private Duration interval = Duration.ofHours(1);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getPublishedTtl() {
            return publishedTtl;
        }

        public void setPublishedTtl(Duration publishedTtl) {
            this.publishedTtl = publishedTtl;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }
    }
}
