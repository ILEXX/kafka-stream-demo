package de.lexx.kafkaDemo.producer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

public abstract class AbstractProducer {

    private static final Logger logger = LoggerFactory.getLogger(AbstractProducer.class);

    public abstract String getTopicName();

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public <T> void sendMessage(String key, T value) {
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(getTopicName(), key, value);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info(String.format("Produced event to topic %s: key = %-10s value = %s", result.getRecordMetadata().topic(), key, value));
            } else {
                ex.printStackTrace(System.out);
            }
        });
    }
}