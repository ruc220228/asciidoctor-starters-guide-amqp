package at.spengergasse.ruc220228.amqpdemo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
@Profile("demo")
public class DemoRunner implements ApplicationRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(DemoRunner.class);

    private final OrderEventPublisher publisher;

    public DemoRunner(OrderEventPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        publish("at", 2);
        publish("de", 1);
        publish("at", 0); // invalid, ends up in the dead-letter queue
    }

    private void publish(String country, int quantity) throws Exception {
        OrderPlaced event = new OrderPlaced(UUID.randomUUID(), UUID.randomUUID(), country, "KEYBOARD-01", quantity);
        this.publisher.publish(event).get(5, TimeUnit.SECONDS);
        LOGGER.info("Broker confirmed {}", event);
    }

}
