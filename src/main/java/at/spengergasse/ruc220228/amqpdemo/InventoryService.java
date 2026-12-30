package at.spengergasse.ruc220228.amqpdemo;

import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

// tag::inventory-service[]
@Service
public class InventoryService {

    private final Set<UUID> processedEvents = new HashSet<>();
    private final Map<String, Integer> reservedUnits = new HashMap<>();

    public synchronized void reserve(OrderPlaced event) {
        if (event.quantity() <= 0) {
            throw new InvalidOrderException("Quantity must be positive: " + event.quantity());
        }
        if (!this.processedEvents.add(event.eventId())) {
            return; // redelivered event, already applied
        }
        this.reservedUnits.merge(event.sku(), event.quantity(), Integer::sum);
    }
    // end::inventory-service[]

    public synchronized int getReservedUnits(String sku) {
        return this.reservedUnits.getOrDefault(sku, 0);
    }

// tag::inventory-service[]

}
// end::inventory-service[]
