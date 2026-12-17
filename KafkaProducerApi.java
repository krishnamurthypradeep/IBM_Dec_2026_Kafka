package com.myapp.kafka.web;

import com.myapp.kafka.domain.Order;
import com.myapp.kafka.producer.OrderEventProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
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
                .thenApply(data -> ResponseEntity.ok().body("Orders Acknowledged"));
    }


    @PostMapping("/without-batch")
    public ResponseEntity<?> publishWithoutBatch(
            @RequestBody List<Order> orders) {

        long startTime = System.nanoTime();

        orderEventProducer.publishWithoutBatch(orders);

        double durationMs =
                (System.nanoTime() - startTime) / 1_000_000.0;

        double throughput =
                orders.size() * 1000.0 / durationMs;

        return ResponseEntity.ok(Map.of(
                "mode", "WITHOUT_BATCH",
                "totalOrders", orders.size(),
                "durationMs", durationMs,
                "throughputPerSecond", throughput,
                "status", "SUCCESS"
        ));
    }
    @PostMapping("/with-batch")
    public ResponseEntity<?> publishWithBatch(
            @RequestBody List<Order> orders) {

        long startTime = System.nanoTime();

        orderEventProducer.publishWithBatch(orders);

        double durationMs =
                (System.nanoTime() - startTime) / 1_000_000.0;

        double throughput =
                orders.size() * 1000.0 / durationMs;

        return ResponseEntity.ok(Map.of(
                "mode", "WITH_BATCH",
                "totalOrders", orders.size(),
                "durationMs", durationMs,
                "throughputPerSecond", throughput,
                "status", "SUCCESS"
        ));
    }
}
