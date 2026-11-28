package ru.grozetsky.consumer.entity;

import lombok.Getter;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Getter
@Setter
@Entity
@Table(name = "processed_events")
public class SinkEvent {

    @Id
    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;
    @Column(name = "user_id", nullable = false)
    private String userId;
    @Column(nullable = false)
    private Long seq;
    @Column(name = "consumer_pod", nullable = false)
    private String consumerPod;
    @Column(nullable = false)
    private String topic;
    @Column(name = "partition", nullable = false)
    private Integer partition;
    @Column(name = "kafka_offset", nullable = false)
    private Long kafkaOffset;
    @Column(name = "processed_at")
    private Instant processedAt = Instant.now();
}
