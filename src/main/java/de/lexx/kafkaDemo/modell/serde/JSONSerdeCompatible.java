package de.lexx.kafkaDemo.modell.serde;


import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import de.lexx.kafkaDemo.modell.*;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = UserData.class, name = "userData"),
        @JsonSubTypes.Type(value = RoleData.class, name = "roleData"),
        @JsonSubTypes.Type(value = RoleProfilObject.class),
        @JsonSubTypes.Type(value = Standort.class),
        @JsonSubTypes.Type(value = UserDataWithStandort.class)
})
public interface JSONSerdeCompatible {
}
