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

    public CarDataProducer getCarDataProducer() {
        return carDataProducer;
    }

    public WheelDataProducer getWheelDataProducer() {
        return wheelDataProducer;
    }

    @Autowired
    private final UserDataProducer userDataProducer;

    @Autowired
    private final RoleDataProducer roleDataProducer;

    @Autowired
    private final CarDataProducer carDataProducer;

    @Autowired
    private final WheelDataProducer wheelDataProducer;

    public ProducerRegistry(UserDataProducer userDataProducer, RoleDataProducer roleDataProducer, CarDataProducer carDataProducer, WheelDataProducer wheelDataProducer) {
        this.userDataProducer = userDataProducer;
        this.roleDataProducer = roleDataProducer;
        this.carDataProducer = carDataProducer;
        this.wheelDataProducer = wheelDataProducer;
    }


}