package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.List;

public record RoleData(java.util.UUID identifier, String externeMail,
                       List<RoleProfilObject> profileObjects) implements JSONSerdeCompatible {
}

