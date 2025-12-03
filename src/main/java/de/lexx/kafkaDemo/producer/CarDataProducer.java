package de.lexx.kafkaDemo.producer;

import org.springframework.stereotype.Service;

@Service
public class CarDataProducer extends  AbstractProducer {
    @Override
    public String getTopicName() {
        return "carData";
    }
}
