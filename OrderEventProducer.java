package com.myapp.kafka.producer;

import com.myapp.kafka.domain.Order;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.RetriableException;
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
                 kafkaTemplate.sendDefault(order.orderId(), orderJson);
         future.orTimeout(30, TimeUnit.SECONDS)
                 .whenCompleteAsync((result,exception)->{
                     if(exception !=null){
                         System.out.printf("Order Request Failed orderId=%d,error=%s%n",
                                 order.orderId(), exception.getMessage());
                        return;
                     }
                     RecordMetadata metadata = result.getRecordMetadata();
                     System.out.printf("Order Sent ASynchronously key=%d, partitions=%d,offset=%d%n",
                             order.orderId(),metadata.partition(),metadata.offset());
                 });
        });
    }


    public CompletableFuture<Void> publishASynchronouslyWithBatch(List<Order> orders){

        List<CompletableFuture<?>> sends =
                orders.stream()
                        .map(order -> {
                            try {
                                String json = objectMapper.writeValueAsString(order);

                                long queuedAt = System.nanoTime();

                                return kafkaTemplate
                                        .sendDefault(order.orderId(), json)
                                        .whenCompleteAsync((result, exception) -> {
                                            long completedAt = System.nanoTime();
                                            long startedAt = System.nanoTime();
                                            double durationMs =
                                                    (completedAt - queuedAt)
                                                            / 1_000_000.0;

                                            if (exception != null) {
                                                Throwable rootCause = getRootCause(exception);
                                                double durationMS = elapsedMilliseconds(startedAt);


                                                if (rootCause instanceof RetriableException) {
                                                    /*
                                                     * The failure was retriable, but Kafka could not complete
                                                     * the send within retries/delivery.timeout.ms.
                                                     */
                                                    System.err.printf(
                                                            "%s RETRIES EXHAUSTED: orderId=%d, " +
                                                                    "duration=%.2f ms, exception=%s, message=%s%n",
                                                            "BATCH",
                                                            order.orderId(),
                                                            durationMs,
                                                            rootCause.getClass().getSimpleName(),
                                                            rootCause.getMessage());
                                                } else {
                                                    /*
                                                     * Examples include serialization errors,
                                                     * invalid topic names and oversized messages.
                                                     */
                                                    System.err.printf(
                                                            "%s NON-RETRIABLE/FINAL FAILURE: orderId=%d, " +
                                                                    "duration=%.2f ms, exception=%s, message=%s%n",
                                                            "BATCH",
                                                            order.orderId(),
                                                            durationMs,
                                                            rootCause.getClass().getSimpleName(),
                                                            rootCause.getMessage());
                                                }
                                                return;
                                            }

                                            System.out.printf(
                                                    "orderId=%d partition=%d " +
                                                            "offset=%d acknowledged after %.2f ms%n",
                                                    order.orderId(),
                                                    result.getRecordMetadata()
                                                            .partition(),
                                                    result.getRecordMetadata()
                                                            .offset(),
                                                    durationMs);
                                        });

                            } catch (Exception exception) {
                                return CompletableFuture.failedFuture(exception);
                            }
                        }).toList();

        return CompletableFuture.allOf(
                sends.toArray(CompletableFuture[]::new));
    }

private Throwable getRootCause(Throwable exception) {
    Throwable cause = exception;

    while (cause.getCause() != null) {
        cause = cause.getCause();
    }

    return cause;
}

private double elapsedMilliseconds(long startedAt) {
    return (System.nanoTime() - startedAt) / 1_000_000.0;
}
}