package ru.grozetsky.producer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.grozetsky.producer.model.Event;

import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import jakarta.annotation.PreDestroy;

@Slf4j
@Component
public class EventGenerator {

    private final KafkaTemplate<String, Event> kafkaTemplate;
    private final int producerId;
    private final String keyMode;
    private final double poisonRate;
    private final Random random = new Random();
    private final Map<Integer, String> userPrefixes = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> userSeqCounters = new ConcurrentHashMap<>();

    private static final String[] TYPES = {"page_view", "add_to_cart", "purchase"};

    public EventGenerator(KafkaTemplate<String, Event> kafkaTemplate,
                          @Value("${app.producer-id}") int producerId,
                          @Value("${app.key-mode}") String keyMode,
                          @Value("${app.poison-rate}") double poisonRate) {
        this.kafkaTemplate = kafkaTemplate;
        this.producerId = producerId;
        this.keyMode = keyMode;
        this.poisonRate = poisonRate;
    }

    @Scheduled(fixedRateString = "${app.events-per-second:200}", timeUnit = TimeUnit.MILLISECONDS)
    public void generate() {
        int userIndex = random.nextInt(10);
        String userId = userPrefixes.computeIfAbsent(userIndex,
                k -> UUID.randomUUID().toString());
        long seq = userSeqCounters
                .computeIfAbsent(userId, k -> new AtomicLong(0))
                .incrementAndGet();

        Event event = new Event();
        event.setEventId(UUID.randomUUID());
        event.setUserId(userId);
        event.setType(TYPES[random.nextInt(TYPES.length)]);
        event.setSeq(seq);
        event.setProducedAt(Instant.now());

        boolean poison = random.nextDouble() < poisonRate;
        event.setPayload(poison ? Map.of("poison", true) : Map.of("source", "producer-" + producerId));

        String key = "none".equalsIgnoreCase(keyMode) ? null : userId;
        kafkaTemplate.send("events", key, event);
    }

    @PreDestroy
    public void flushOnShutdown() {
        log.info("SIGTERM received, flushing producer buffer...");
        kafkaTemplate.flush();
        log.info("Producer buffer flushed.");
    }
}
