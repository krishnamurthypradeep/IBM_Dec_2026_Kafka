package com.myapp.kafka.web;

import com.myapp.kafka.domain.Order;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("api/v1/orders")
public class OrdersApi {

    private final StreamsBuilderFactoryBean factoryBean;
    public OrdersApi(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }


    @GetMapping("/{orderId}")
    public Order getOrder(@PathVariable Integer orderId){
       KafkaStreams streams = factoryBean.getKafkaStreams();
       if(streams == null){
           throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
       }
      ReadOnlyKeyValueStore store= streams.store(StoreQueryParameters
               .fromNameAndType("orders-current-state-store",
                       QueryableStoreTypes.keyValueStore()));
       Order order = (Order)store.get(orderId);
       if(order ==null){
           throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
       }
       return order;
    }
}
