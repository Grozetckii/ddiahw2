package ru.grozetsky.consumer.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.grozetsky.consumer.EventConsumer;

import java.util.Map;

@RestController
@RequestMapping("/metrics")
@RequiredArgsConstructor
public class MetricsController {

    private final EventConsumer eventConsumer;

    @GetMapping("/duplicates")
    public Map<String, Object> duplicates() {
        return Map.of(
                "pod", System.getenv().getOrDefault("CONSUMER_POD", "unknown"),
                "duplicates", eventConsumer.getDuplicateCount()
        );
    }
}
