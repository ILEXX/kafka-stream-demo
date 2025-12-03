// java
package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class WheelDataList implements JSONSerdeCompatible {
    private final List<WheelData> items;

    public WheelDataList() {
        this.items = new ArrayList<>();
    }

    public WheelDataList(List<WheelData> items) {
        this.items = new ArrayList<>(Objects.requireNonNull(items));
    }

    public WheelDataList add(WheelData wheelData) {
        List<WheelData> copy = new ArrayList<>(this.items);
        copy.add(wheelData);
        return new WheelDataList(copy);
    }

    public List<WheelData> getItems() {
        return Collections.unmodifiableList(items);
    }

    @Override
    public String toString() {
        return "WheelDataList{" + "items=" + items + '}';
    }
}
