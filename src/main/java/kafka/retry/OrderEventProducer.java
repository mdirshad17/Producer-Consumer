package kafka.retry;

import kafka.retry.model.OrderEvent;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.kafka.support.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderEventProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventProducer.class);
    private static final String TOPIC = "order-events";

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderEventProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishEvent(OrderEvent event) {
        // We use the orderId as the key to ensure messages for the same order go to the same partition
        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(TOPIC, event.orderId(), event);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Failed to send event for order {}: {}", event.orderId(), exception.getMessage());
                // In production, you might throw an exception here to fail the upstream transaction
            } else {
                log.info("Successfully sent event for order {} to partition {} with offset {}",
                        event.orderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
