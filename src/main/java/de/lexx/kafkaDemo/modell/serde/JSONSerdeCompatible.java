package de.lexx.kafkaDemo.modell.serde;


import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import de.lexx.kafkaDemo.modell.RoleData;
import de.lexx.kafkaDemo.modell.RoleProfilObject;
import de.lexx.kafkaDemo.modell.UserData;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = UserData.class, name = "userData"),
        @JsonSubTypes.Type(value = RoleData.class, name = "roleData"),
        @JsonSubTypes.Type(value = RoleProfilObject.class)
})
public interface JSONSerdeCompatible {
}
