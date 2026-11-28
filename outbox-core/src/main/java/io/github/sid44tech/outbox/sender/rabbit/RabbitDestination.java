package io.github.sid44tech.outbox.sender.rabbit;

/**
 * Where to publish a message in RabbitMQ, parsed from an outbox destination.
 * <ul>
 *     <li>{@code "orders.exchange/order.placed"} publishes to exchange
 *     {@code orders.exchange} with routing key {@code order.placed}</li>
 *     <li>{@code "orders"} (no slash) publishes through the default exchange, which
 *     routes straight to the queue named {@code orders}</li>
 * </ul>
 */
public record RabbitDestination(String exchange, String routingKey) {

    public static RabbitDestination parse(String destination) {
        int slash = destination.indexOf('/');
        if (slash < 0) {
            return new RabbitDestination("", destination);
        }
        return new RabbitDestination(destination.substring(0, slash), destination.substring(slash + 1));
    }
}
