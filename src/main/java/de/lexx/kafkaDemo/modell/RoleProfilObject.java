package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

public record RoleProfilObject(String object, String profil) implements JSONSerdeCompatible { }
