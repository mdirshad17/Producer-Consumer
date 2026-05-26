package kafka.retry.model;

public record OrderEvent(String orderId,
                         String customerId,
                         Double amount,
                         String status) {
}
