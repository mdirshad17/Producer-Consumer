package kafka.retry;
import kafka.retry.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    @RetryableTopic(
            attempts = "3",
            backOff = @BackOff(delay = 1000, multiplier = 2.0, maxDelay = 5000),
            numPartitions="3",
            retryTopicSuffix = "-retry",
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(topics = "order-events")
    public void consume(OrderEvent event,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        // THIS is the new header you need:
                        @Header(name = RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS, defaultValue = "1") int attempt) {

        log.info("Processing order: {} | Partition: {} | Attempt: {}", event.orderId(), partition, attempt);

        processOrder(event);
    }

    private void processOrder(OrderEvent event) {
        if (event.amount() < 0) {
            log.warn("Invalid amount for order {}. Triggering retry.", event.orderId());
            throw new IllegalArgumentException("Order amount cannot be negative");
        }
        log.info("Order {} processed successfully.", event.orderId());
    }

    @DltHandler
    public void handleDlt(OrderEvent event,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage) {

        log.error("DLT Reached for order {}. Topic: {}. Reason: {}", event.orderId(), topic, exceptionMessage);
    }
}