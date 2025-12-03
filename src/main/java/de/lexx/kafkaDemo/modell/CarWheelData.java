// java
package de.lexx.kafkaDemo.modell;

import de.lexx.kafkaDemo.modell.serde.JSONSerdeCompatible;

public class CarWheelData implements JSONSerdeCompatible {
    private CarData carData;
    private WheelDataList wheelDataList;

    public CarWheelData() {
    }

    // Neuer Konstruktor, der vom Processor verwendet wird
    public CarWheelData(CarData carData, WheelDataList wheelDataList) {
        this.carData = carData;
        this.wheelDataList = wheelDataList;
    }

    public CarData getCarData() {
        return carData;
    }

    public WheelDataList getWheelDataList() {
        return wheelDataList;
    }

    public void setCarData(CarData carData) {
        this.carData = carData;
    }

    public void setWheelDataList(WheelDataList wheelDataList) {
        this.wheelDataList = wheelDataList;
    }
}
