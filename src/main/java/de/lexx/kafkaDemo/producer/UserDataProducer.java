package de.lexx.kafkaDemo.producer;

import org.springframework.stereotype.Service;

@Service
public class UserDataProducer extends AbstractProducer {

    @Override
    public String getTopicName() {
        return "userData";
    }
}
