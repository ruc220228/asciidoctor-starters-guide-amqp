package at.spengergasse.ruc220228.amqpdemo;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Import(TestcontainersConfig.class)
class OrderMessagingTests {

    @Autowired
    OrderEventPublisher publisher;

    @Autowired
    InventoryService inventoryService;

    @Autowired
    RabbitTemplate rabbitTemplate;

    @Autowired
    AmqpAdmin amqpAdmin;

    @Autowired
    @Qualifier("inventoryBinding")
    Binding inventoryBinding;

    @MockitoBean
    NotificationService notificationService;

    @Test
    void deliversEventToAllMatchingQueues() throws Exception {
        OrderPlaced event = order("at", "FANOUT", 2);

        publish(event);

        verify(this.notificationService, timeout(5000)).notifyCustomer(event, event.eventId().toString());
        await().untilAsserted(() -> assertThat(this.inventoryService.getReservedUnits("FANOUT")).isEqualTo(2));
    }

    // tag::duplicate[]
    @Test
    void appliesRedeliveredEventOnce() throws Exception {
        OrderPlaced event = order("de", "DUPLICATE", 3);
        OrderPlaced marker = order("de", "MARKER", 1);

        publish(event);
        publish(event);
        publish(marker);

        await().untilAsserted(() -> assertThat(this.inventoryService.getReservedUnits("MARKER")).isEqualTo(1));
        assertThat(this.inventoryService.getReservedUnits("DUPLICATE")).isEqualTo(3);
    }
    // end::duplicate[]

    @Test
    void deadLettersInvalidOrderWithoutRetry() throws Exception {
        OrderPlaced event = order("de", "INVALID", 0);
        long start = System.nanoTime();

        publish(event);

        assertDeadLettered(event, MessagingConfig.INVENTORY_QUEUE);
        // The first retry alone would wait for 500 ms
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(500));
    }

    @Test
    void deadLettersEventAfterExhaustedRetries() throws Exception {
        OrderPlaced event = order("at", "FAILING", 1);
        doThrow(new IllegalStateException("Mail server down")).when(this.notificationService)
                .notifyCustomer(eq(event), any());

        publish(event);

        assertDeadLettered(event, MessagingConfig.NOTIFICATION_QUEUE);
        verify(this.notificationService, times(4)).notifyCustomer(eq(event), any());
    }

    @Test
    void reportsUnroutableEvent() {
        this.amqpAdmin.removeBinding(this.inventoryBinding);
        try {
            assertThatThrownBy(() -> publish(order("de", "UNROUTABLE", 1)))
                    .hasCauseInstanceOf(AmqpException.class)
                    .hasMessageContaining("No queue bound for routing key order.placed.de");
        } finally {
            this.amqpAdmin.declareBinding(this.inventoryBinding);
        }
    }

    private void publish(OrderPlaced event) throws Exception {
        this.publisher.publish(event).get(5, TimeUnit.SECONDS);
    }

    private void assertDeadLettered(OrderPlaced event, String sourceQueue) {
        Message message = this.rabbitTemplate.receive(MessagingConfig.DEAD_LETTER_QUEUE, 10_000);
        assertThat(message).isNotNull();
        assertThat(message.getMessageProperties().getMessageId()).isEqualTo(event.eventId().toString());
        assertThat(message.getMessageProperties().getXDeathHeader()).singleElement().satisfies(death -> {
            assertThat(death.get("queue")).isEqualTo(sourceQueue);
            assertThat(death.get("reason")).isEqualTo("rejected");
        });
    }

    private static OrderPlaced order(String country, String sku, int quantity) {
        return new OrderPlaced(UUID.randomUUID(), UUID.randomUUID(), country, sku, quantity);
    }

}
