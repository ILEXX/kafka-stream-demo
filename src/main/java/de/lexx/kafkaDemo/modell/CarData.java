package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.UUID;

public record CarData (
    UUID identifier,
    String dType,
    String name,
    UUID ref
) implements JSONSerdeCompatible {}
