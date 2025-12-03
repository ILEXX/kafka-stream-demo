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
        List<RoleProfilObject> profileObjects,
        String standortBezeichnung
) implements JSONSerdeCompatible {


    public EnrichedUserData(RoleData roleData, UserDataWithStandort userDataWithStandort) {
        this(
            userDataWithStandort.identifier(),
            userDataWithStandort.name(),
            userDataWithStandort.vorname(),
            userDataWithStandort.email(),
            userDataWithStandort.telefon(),
            userDataWithStandort.fax(),
            userDataWithStandort.windowskennung(),
            roleData.externeMail(),
            roleData.profileObjects(),
            userDataWithStandort.standortBezeichnung()
        );
    }
}
