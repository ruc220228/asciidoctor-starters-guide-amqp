package at.spengergasse.ruc220228.amqpdemo;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class OrderEventPublisher {

    private final RabbitTemplate rabbitTemplate;

    public OrderEventPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    // tag::publisher[]
    public CompletableFuture<Void> publish(OrderPlaced event) {
        String routingKey = "order.placed." + event.country();
        String messageId = event.eventId().toString();
        CorrelationData correlation = new CorrelationData(messageId);
        this.rabbitTemplate.convertAndSend(MessagingConfig.ORDERS_EXCHANGE, routingKey, event, message -> {
            message.getMessageProperties().setMessageId(messageId); // <1>
            return message;
        }, correlation); // <2>
        return correlation.getFuture()
                .thenAccept(confirm -> verify(confirm, correlation.getReturned())); // <3>
    }
    // end::publisher[]

    // tag::verify[]
    private static void verify(CorrelationData.Confirm confirm, @Nullable ReturnedMessage returned) {
        if (!confirm.ack()) {
            throw new AmqpException("Broker rejected message: " + confirm.reason());
        }
        if (returned != null) {
            throw new AmqpException("No queue bound for routing key " + returned.getRoutingKey());
        }
    }
    // end::verify[]

}
