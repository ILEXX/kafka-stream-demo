package de.lexx.kafkaDemo.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class ProducerRegistry {
    public UserDataProducer getUserDataProducer() {
        return userDataProducer;
    }

    public RoleDataProducer getRoleDataProducer() {
        return roleDataProducer;
    }

    @Autowired
    private final UserDataProducer userDataProducer;

    @Autowired
    private final RoleDataProducer roleDataProducer;

    public ProducerRegistry(UserDataProducer userDataProducer, RoleDataProducer roleDataProducer) {
        this.userDataProducer = userDataProducer;
        this.roleDataProducer = roleDataProducer;
    }


}