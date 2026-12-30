package at.spengergasse.ruc220228.amqpdemo;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitListenerRetrySettingsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

@Configuration(proxyBeanMethods = false)
public class MessagingConfig {

    public static final String ORDERS_EXCHANGE = "orders";
    public static final String DEAD_LETTER_EXCHANGE = "orders.dlx";
    public static final String INVENTORY_QUEUE = "inventory.order-placed";
    public static final String NOTIFICATION_QUEUE = "notification.order-placed";
    public static final String DEAD_LETTER_QUEUE = "orders.dead-letter";

    // tag::topology[]
    @Bean
    TopicExchange ordersExchange() {
        return new TopicExchange(ORDERS_EXCHANGE);
    }

    @Bean
    Queue inventoryQueue() {
        return QueueBuilder.durable(INVENTORY_QUEUE)
                .quorum()
                .deadLetterExchange(DEAD_LETTER_EXCHANGE)
                .build();
    }

    @Bean
    Binding inventoryBinding(Queue inventoryQueue, TopicExchange ordersExchange) {
        return BindingBuilder.bind(inventoryQueue).to(ordersExchange).with("order.placed.*");
    }
    // end::topology[]

    @Bean
    Queue notificationQueue() {
        return QueueBuilder.durable(NOTIFICATION_QUEUE)
                .quorum()
                .deadLetterExchange(DEAD_LETTER_EXCHANGE)
                .build();
    }

    @Bean
    Binding notificationBinding(Queue notificationQueue, TopicExchange ordersExchange) {
        return BindingBuilder.bind(notificationQueue).to(ordersExchange).with("order.placed.at");
    }

    // tag::dead-letter[]
    @Bean
    FanoutExchange deadLetterExchange() {
        return new FanoutExchange(DEAD_LETTER_EXCHANGE);
    }

    @Bean
    Queue deadLetterQueue() {
        return QueueBuilder.durable(DEAD_LETTER_QUEUE).quorum().build();
    }

    @Bean
    Binding deadLetterBinding(Queue deadLetterQueue, FanoutExchange deadLetterExchange) {
        return BindingBuilder.bind(deadLetterQueue).to(deadLetterExchange);
    }
    // end::dead-letter[]

    // tag::converter[]
    @Bean
    JacksonJsonMessageConverter messageConverter(JsonMapper jsonMapper) {
        return new JacksonJsonMessageConverter(jsonMapper);
    }
    // end::converter[]

    // tag::retry-customizer[]
    @Bean
    RabbitListenerRetrySettingsCustomizer retrySettingsCustomizer() {
        return settings -> settings.setExceptionExcludes(
                List.of(InvalidOrderException.class, MessageConversionException.class));
    }
    // end::retry-customizer[]

}
