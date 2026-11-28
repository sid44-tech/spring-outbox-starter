package io.github.sid44tech.outbox.example;

import io.github.sid44tech.outbox.example.order.Order;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
class OrderController {

    private final OrderService orderService;

    OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    OrderResponse placeOrder(@RequestBody PlaceOrderRequest request) {
        Order order = orderService.placeOrder(request.customerId(), request.amount());
        return new OrderResponse(order.getId(), order.getCustomerId(), order.getAmount());
    }

    record PlaceOrderRequest(String customerId, BigDecimal amount) {
    }

    record OrderResponse(UUID id, String customerId, BigDecimal amount) {
    }
}
