package de.lexx.kafkaDemo.producer;

import org.springframework.stereotype.Service;

@Service
public class WheelDataProducer extends  AbstractProducer{
    @Override
    public String getTopicName() {
        return "wheelData";
    }
}
