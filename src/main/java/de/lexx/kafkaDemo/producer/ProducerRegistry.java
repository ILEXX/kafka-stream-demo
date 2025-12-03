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
    public StandortProducer getStandortProducer() {
        return standortProducer;
    }

    @Autowired
    private final UserDataProducer userDataProducer;

    @Autowired
    private final RoleDataProducer roleDataProducer;

    @Autowired
    private final StandortProducer standortProducer;


    public ProducerRegistry(UserDataProducer userDataProducer, RoleDataProducer roleDataProducer, StandortProducer standortProducer) {
        this.userDataProducer = userDataProducer;
        this.roleDataProducer = roleDataProducer;
        this.standortProducer = standortProducer;
    }


}