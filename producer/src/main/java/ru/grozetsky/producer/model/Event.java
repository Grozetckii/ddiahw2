package ru.grozetsky.producer.model;

import lombok.Getter;
import lombok.Setter;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Getter
@Setter
public class Event {
    private UUID eventId;
    private String userId;
    private String type;
    private long seq;
    private Instant producedAt;
    private Map<String, Object> payload;
}
