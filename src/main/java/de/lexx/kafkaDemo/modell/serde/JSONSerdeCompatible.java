package de.lexx.kafkaDemo.modell.serde;


import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import de.lexx.kafkaDemo.modell.*;

@JsonTypeInfo(
        use = JsonTypeInfo.Id.NAME,
        include = JsonTypeInfo.As.PROPERTY,
        property = "type"
)
@JsonSubTypes({
        @JsonSubTypes.Type(value = UserData.class, name = "userData"),
        @JsonSubTypes.Type(value = RoleData.class, name = "roleData"),
        @JsonSubTypes.Type(value = CarData.class, name = "carData"),
        @JsonSubTypes.Type(value = WheelData.class, name = "wheelData"),
        @JsonSubTypes.Type(value = RoleProfilObject.class),
        @JsonSubTypes.Type(value = WheelDataList.class),
        @JsonSubTypes.Type(value = CarWheelData.class),
        @JsonSubTypes.Type(value = CarWheelBrandLineData.class),

})
public interface JSONSerdeCompatible {
}
