// java
package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

public class CarWheelBrandLineData implements JSONSerdeCompatible {
    private CarWheelData brandData;
    private CarWheelData lineData;

    public CarWheelBrandLineData() {
    }

    // Neuer Konstruktor, der vom Processor verwendet wird
    public CarWheelBrandLineData(CarWheelData lineData, CarWheelData brandData) {
        this.brandData = brandData;
        this.lineData = lineData;
    }

    public CarWheelData getBrandData() {
        return brandData;
    }
    public CarWheelData getLineData() {
        return lineData;
    }
    public void setBrandData(CarWheelData brandData) {
        this.brandData = brandData;
    }
    public void setLineData(CarWheelData lineData) {
        this.lineData = lineData;
    }
}
