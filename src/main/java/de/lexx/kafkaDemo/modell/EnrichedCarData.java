package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.List;
import java.util.UUID;

public record EnrichedCarData (
        String identifier,
        CarWheelData car,
        CarWheelData line,
        CarWheelData brand

) implements JSONSerdeCompatible {
    public EnrichedCarData(CarWheelData car, CarWheelData line, CarWheelData brand) {
        this(
                car.getCarData().identifier(),
                car,
                line,
                brand
        );
    }
}
