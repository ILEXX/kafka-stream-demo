package de.lexx.kafkaDemo.producer;

import org.springframework.stereotype.Service;

@Service
public class RoleDataProducer extends AbstractProducer {

    @Override
    public String getTopicName() {
        return "roleData";
    }
}
