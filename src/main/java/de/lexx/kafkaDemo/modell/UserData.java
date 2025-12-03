package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.UUID;

public record UserData(
        UUID identifier,
        String name,
        String vorname,
        String email,
        String telefon,
        String fax,
        String windowskennung,
        String standortNr
) implements JSONSerdeCompatible {


}
