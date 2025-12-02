package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.List;
import java.util.UUID;

public record EnrichedUserData(
        UUID identifier,
        String name,
        String vorname,
        String email,
        String telefon,
        String fax,
        String windowskennung,
        String externeMail,
        List<RoleProfilObject> profileObjects
) implements JSONSerdeCompatible {
    
    // Custom constructor that takes both UserData and RoleData
    public EnrichedUserData(UserData userData, RoleData roleData) {
        this(
                userData.identifier(),
                userData.name(),
                userData.vorname(),
                userData.email(),
                userData.telefon(),
                userData.fax(),
                userData.windowskennung(),
                roleData.externeMail(),
                roleData.profileObjects()
        );
    }
}
