package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.UUID;

public record CarData (
    String identifier,
    String dType,
    String name,
    String ref
) implements JSONSerdeCompatible {}
