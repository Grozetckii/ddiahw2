package ru.grozetsky.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.grozetsky.consumer.entity.SinkEvent;
import ru.grozetsky.consumer.model.Event;
import ru.grozetsky.consumer.repository.SinkEventRepository;

import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Component
public class EventConsumer {

    private final SinkEventRepository repository;
    private final String podName;
    private final long processingDelayMs;
    private final AtomicLong duplicateCounter = new AtomicLong(0);

    public EventConsumer(SinkEventRepository repository,
                         @Value("${app.consumer-pod}") String podName,
                         @Value("${app.processing-delay-ms}") long processingDelayMs) {
        this.repository = repository;
        this.podName = podName;
        this.processingDelayMs = processingDelayMs;
    }

    @KafkaListener(topics = "events", groupId = "events-processor")
    public void consume(ConsumerRecord<String, Event> record) {
        Event event = record.value();

        try {
            Thread.sleep(processingDelayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted", e);
        }

        if (isPoison(event)) {
            throw new RuntimeException("Poison event: " + event.getEventId());
        }

        SinkEvent sinkEvent = new SinkEvent();
        sinkEvent.setEventId(event.getEventId());
        sinkEvent.setUserId(event.getUserId());
        sinkEvent.setSeq(event.getSeq());
        sinkEvent.setConsumerPod(podName);
        sinkEvent.setTopic(record.topic());
        sinkEvent.setPartition(record.partition());
        sinkEvent.setKafkaOffset(record.offset());

        boolean inserted = repository.insertIfAbsent(sinkEvent);

        if (inserted) {
            log.info("Processed event {} (user={}, seq={}) by {}",
                    event.getEventId(), event.getUserId(), event.getSeq(), podName);
        } else {
            duplicateCounter.incrementAndGet();
            log.info("Duplicate event {} skipped (total: {})",
                    event.getEventId(), duplicateCounter.get());
        }
    }

    private boolean isPoison(Event event) {
        return event.getPayload() != null
                && Boolean.TRUE.equals(event.getPayload().get("poison"));
    }

    public long getDuplicateCount() {
        return duplicateCounter.get();
    }
}