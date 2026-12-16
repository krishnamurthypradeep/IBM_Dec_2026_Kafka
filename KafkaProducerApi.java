package com.myapp.kafka.web;

import com.myapp.kafka.domain.Order;
import com.myapp.kafka.producer.OrderEventProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("api/v1/orders")
public class KafkaProducerApi {

    private OrderEventProducer orderEventProducer;
    public KafkaProducerApi(OrderEventProducer orderEventProducer) {
        this.orderEventProducer = orderEventProducer;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<String>>
    processOrders(@RequestBody List<Order> orders){
        return orderEventProducer
                .publishASynchronouslyWithBatch(orders)
                .thenApply(data -> ResponseEntity.ok().body(data.toString()));
    }
}
