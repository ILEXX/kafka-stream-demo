// java
package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

public class CarWheelBrandLineModelData implements JSONSerdeCompatible {
    private CarWheelBrandLineData brandLineData;
    private CarWheelData modelData;

    public CarWheelBrandLineModelData() {
    }

    // Neuer Konstruktor, der vom Processor verwendet wird
    public CarWheelBrandLineModelData(CarWheelData modelData, CarWheelBrandLineData brandLineData) {
        this.brandLineData = brandLineData;
        this.modelData = modelData;
    }

    public CarWheelBrandLineData getBrandLineData() {
        return brandLineData;
    }
    public CarWheelData getModelData() {
        return modelData;
    }

    public void setBrandLineData(CarWheelBrandLineData brandLineData) {
        this.brandLineData = brandLineData;
    }
    public void setModelData(CarWheelData modelData) {
        this.modelData = modelData;
    }
}
