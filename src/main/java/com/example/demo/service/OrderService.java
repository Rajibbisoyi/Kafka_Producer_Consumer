package com.example.demo.service;
import com.example.demo.entity.Order;
import com.example.demo.entity.OutboxEvent;
import com.example.demo.repository.OrderRepository;
import com.example.demo.repository.OutboxEventRepository;

import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository
    ) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
    }
    @Transactional
    public void createOrder(String orderId) {
        System.out.println("Creating order: " + orderId);
        // 1. Save business data
        Order order = new Order(orderId);
        orderRepository.save(order);
        System.out.println("Order saved");
        // 2. Create event
        String payload = "{\"orderId\":\"" + orderId + "\"}";
        String eventId = UUID.randomUUID().toString();
        OutboxEvent event = new OutboxEvent(
                eventId,
                "ORDER_CREATED",
                orderId,
                payload,
                "NEW"
        );
        // 3. Save event in SAME transaction
        outboxEventRepository.save(event);
        System.out.println("Outbox event saved");
        // Transaction commits when this method successfully returns.
    }
}