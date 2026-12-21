package com.myapp.kafka.web;

import com.myapp.kafka.domain.Order;
import com.myapp.kafka.topology.OrdersKTableTopology;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/orders/state")
public class OrdersApi {

    private final StreamsBuilderFactoryBean factoryBean;

    public OrdersApi(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    @GetMapping("/{orderId}")
    public Order getOrder(@PathVariable("orderId") Integer orderId) {

        KafkaStreams streams = factoryBean.getKafkaStreams();

        if (streams == null ||
                streams.state() != KafkaStreams.State.RUNNING) {

            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka Streams is not ready"
            );
        }

        ReadOnlyKeyValueStore<Integer, Order> store;

        try {

            store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            OrdersKTableTopology.STORE_NAME,
                            QueryableStoreTypes.keyValueStore()
                    )
            );

        } catch (InvalidStateStoreException ex) {

            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "State store is unavailable",
                    ex
            );
        }

        Order order = store.get(orderId);

        if (order == null) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND,
                    "Order not found: " + orderId
            );
        }

        return order;
    }
}