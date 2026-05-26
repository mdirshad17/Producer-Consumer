package kafka.retry;

import org.springframework.context.annotation.Configuration;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    // Set to your required scalability target (e.g., 30 for production)
    private static final int PARTITIONS = 3;

    // Use 1 for local Docker, but ALWAYS use 3 in Production for high availability
    private static final int REPLICAS = 3;

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events")
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    // Attempt 2 (First Retry) - 1 second delay
    @Bean
    public NewTopic orderEventsRetry0Topic() {
        return TopicBuilder.name("order-events-retry-0")
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    // Attempt 3 (Second Retry) - 2 second delay
    @Bean
    public NewTopic orderEventsRetry1Topic() {
        return TopicBuilder.name("order-events-retry-1")
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }

    // Dead Letter Queue - Exhausted all retries
    @Bean
    public NewTopic orderEventsDltTopic() {
        return TopicBuilder.name("order-events-dlt")
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .build();
    }
}