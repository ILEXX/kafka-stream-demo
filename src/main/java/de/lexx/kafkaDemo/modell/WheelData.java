package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.List;
import java.util.UUID;

public record WheelData (
        UUID identifier,
        String name,
        UUID carRef
) implements JSONSerdeCompatible {
    
}

