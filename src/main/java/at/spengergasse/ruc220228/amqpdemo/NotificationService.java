package at.spengergasse.ruc220228.amqpdemo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class NotificationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(NotificationService.class);

    public void notifyCustomer(OrderPlaced event, String messageId) {
        LOGGER.info("Notifying customer about order {} (message {})", event.orderId(), messageId);
    }

}
