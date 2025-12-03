package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

public record Standort(
        String standortNr, // key
        String bezeichnung
) implements JSONSerdeCompatible {
}
