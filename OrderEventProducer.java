package com.myapp.kafka.producer;

import com.myapp.kafka.domain.Order;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class OrderEventProducer {

    // Is the wrapper to KafkaProducer
    private KafkaTemplate<Integer, String> kafkaTemplate;

    private ObjectMapper objectMapper;

    public OrderEventProducer(KafkaTemplate<Integer, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void publishSynchronously(List<Order> orders){
        orders.forEach(order -> {
            String orderJson = objectMapper.writeValueAsString(order);
            CompletableFuture<SendResult<Integer, String>> future =
                    kafkaTemplate.send("orders", orderJson);
            try {
                // blocking
                SendResult<Integer,String> result = future.get(30,TimeUnit.MICROSECONDS);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            } catch (TimeoutException e) {
                throw new RuntimeException(e);
            }
        });
    }


    public void publishAsynchronously(List<Order> orders){
        orders.forEach(order -> {
          String orderJson =  objectMapper.writeValueAsString(order);
         CompletableFuture<SendResult<Integer,String>> future =
                 kafkaTemplate.send("orders", orderJson);
         future.orTimeout(30, TimeUnit.MICROSECONDS)
                 .whenCompleteAsync((result,exception)->{
                     if(exception !=null){
                         System.out.printf("Order Request Failed orderId=%d,error=%s%n",
                                 order.orderId(), exception.getMessage());
                     }
                     RecordMetadata metadata = result.getRecordMetadata();
                     System.out.printf("Order Sent ASynchronously key=%d, partitions=%d,offset=%d%n",
                             order.orderId(),metadata.partition(),metadata.offset());
                 });
        });
    }

}
