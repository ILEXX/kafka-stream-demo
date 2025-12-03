package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.UUID;

public record UserDataWithStandort (
        UUID identifier,
        String name,
        String vorname,
        String email,
        String telefon,
        String fax,
        String windowskennung,
        String standortBezeichnung
) implements JSONSerdeCompatible {

    public UserDataWithStandort(UserData userData,  Standort standort) {
        this(
                userData.identifier(),
                userData.name(),
                userData.vorname(),
                userData.email(),
                userData.telefon(),
                userData.fax(),
                userData.windowskennung(),
                standort.bezeichnung()
        );
    }
}
