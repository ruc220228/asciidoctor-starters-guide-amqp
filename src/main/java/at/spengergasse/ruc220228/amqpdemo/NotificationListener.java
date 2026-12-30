package at.spengergasse.ruc220228.amqpdemo;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class NotificationListener {

    private final NotificationService notificationService;

    public NotificationListener(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    // tag::listener[]
    @RabbitListener(queues = MessagingConfig.NOTIFICATION_QUEUE, concurrency = "2-4")
    void onOrderPlaced(OrderPlaced event, @Header(AmqpHeaders.MESSAGE_ID) String messageId) {
        this.notificationService.notifyCustomer(event, messageId);
    }
    // end::listener[]

}
