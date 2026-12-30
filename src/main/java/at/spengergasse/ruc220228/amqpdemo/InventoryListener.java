package at.spengergasse.ruc220228.amqpdemo;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryListener {

    private final InventoryService inventoryService;

    public InventoryListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    // tag::listener[]
    @RabbitListener(queues = MessagingConfig.INVENTORY_QUEUE)
    void onOrderPlaced(OrderPlaced event) {
        this.inventoryService.reserve(event);
    }
    // end::listener[]

}
