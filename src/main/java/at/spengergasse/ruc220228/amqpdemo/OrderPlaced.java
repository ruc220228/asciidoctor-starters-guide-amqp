package at.spengergasse.ruc220228.amqpdemo;

import java.util.UUID;

// tag::event[]
public record OrderPlaced(UUID eventId, UUID orderId, String country, String sku, int quantity) {}
// end::event[]
