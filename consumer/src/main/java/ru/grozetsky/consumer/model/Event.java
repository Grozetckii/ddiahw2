package ru.grozetsky.consumer.model;

import lombok.Data;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
public class Event {
    private UUID eventId;
    private String userId;
    private String type;
    private Long seq;
    private Instant producedAt;
    private Map<String, Object> payload;
}
