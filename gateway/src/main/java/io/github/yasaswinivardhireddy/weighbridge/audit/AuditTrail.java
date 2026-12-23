package io.github.yasaswinivardhireddy.weighbridge.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.weighbridge.common.ApiException;
import io.github.yasaswinivardhireddy.weighbridge.common.WeighbridgeProperties;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.ExponentialBackOff;

/** The audit trail: queries are recorded in Kafka before they run, then stored from there. */
@Component
public class AuditTrail {

    private static final Logger log = LoggerFactory.getLogger(AuditTrail.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final AuditStore store;
    private final WeighbridgeProperties.Audit properties;

    AuditTrail(KafkaTemplate<String, String> kafka, ObjectMapper json, AuditStore store,
               WeighbridgeProperties properties) {
        this.kafka = kafka;
        this.json = json;
        this.store = store;
        this.properties = properties.audit();
    }

    /** Returns once Kafka has the event on every in-sync replica. Without that, the query must not run. */
    public void record(AuditEvent event) {
        try {
            kafka.send(properties.topic(), event.team(), json.writeValueAsString(event))
                    .get(properties.timeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        } catch (ExecutionException | TimeoutException | JsonProcessingException | RuntimeException e) {
            log.error("Audit event for run {} could not be recorded", event.runId(), e);
            throw unavailable();
        }
    }

    @KafkaListener(topics = "${weighbridge.audit.topic:query-audit}", groupId = "audit-store")
    void store(String message) throws JsonProcessingException {
        store.save(json.readValue(message, AuditEvent.class));
    }

    private static ApiException unavailable() {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "audit_unavailable",
                "The query did not run, because it could not be recorded in the audit trail.");
    }

    @Component
    static class Topic {

        @Bean
        NewTopic auditTopic(WeighbridgeProperties properties) {
            return TopicBuilder.name(properties.audit().topic()).partitions(6).replicas(properties.audit().replicas())
                    .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(Duration.ofDays(7).toMillis())).build();
        }

        /** Waits as long as the store is down. Only a message that can never be read goes to the dead-letter topic. */
        @Bean
        DefaultErrorHandler auditErrorHandler(KafkaTemplate<String, String> kafka) {
            ExponentialBackOff retries = new ExponentialBackOff(500, 2);
            retries.setMaxInterval(30_000);
            DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafka), retries);
            handler.addNotRetryableExceptions(JsonProcessingException.class);
            return handler;
        }
    }
}
