package ru.grozetsky.consumer.repository;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.grozetsky.consumer.entity.SinkEvent;

import java.util.UUID;

public interface SinkEventRepository extends JpaRepository<SinkEvent, UUID> {

    default boolean insertIfAbsent(SinkEvent event) {
        try {
            save(event);
            return true;
        } catch (DataIntegrityViolationException e) {
            return false;
        }
    }
}
