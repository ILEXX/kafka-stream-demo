package de.lexx.kafkaDemo.producer;

import org.springframework.stereotype.Service;

@Service
public class StandortProducer extends AbstractProducer {

    @Override
    public String getTopicName() {
        return "standortData";
    }
}
