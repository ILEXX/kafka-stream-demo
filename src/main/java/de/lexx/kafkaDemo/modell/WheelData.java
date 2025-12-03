package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.List;
import java.util.UUID;

public record WheelData (
        String identifier,
        String name,
        String carRef
) implements JSONSerdeCompatible {
    
}

