
        package de.lexx.kafkaDemo.processor;

import de.lexx.kafkaDemo.modell.*;
import de.lexx.kafkaDemo.modell.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

        @Service
public class CarWheelDataProcessor {
    private final Logger logger = LoggerFactory.getLogger(CarWheelDataProcessor.class);

    @Bean
    public KStream<String, CarWheelBrandLineData> processCarWheelData(StreamsBuilder builder) {
        KTable<String, CarData> carDataKTable = builder.table(
                "carData",
                Consumed.with(Serdes.String(), new JsonSerde<CarData>()),
                Materialized.as("car-data-store")
        );

        KTable<String, WheelData> wheelDataKTable = builder.table(
                "wheelData",
                Consumed.with(Serdes.String(), new JsonSerde<WheelData>()),
                Materialized.as("wheel-data-store-raw")
        );

        // Konvertiere KTable -> KStream, re-key auf carRef und aggregiere immutabel
        KTable<String, WheelDataList> wheelListKTable = wheelDataKTable
                .toStream()
                .filter((String k, WheelData v) -> v != null && v.carRef() != null)
                .selectKey((String k, WheelData v) -> v.carRef().toString())
                .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<WheelData>()))
                .aggregate(
                        WheelDataList::new,
                        (String aggKey, WheelData value, WheelDataList aggregate) -> {
                            // nicht-mutierende Aggregation: neues WheelDataList-Objekt zurückgeben
                            List<WheelData> copy = new ArrayList<>(aggregate.getItems());
                            copy.add(value);
                            return new WheelDataList(copy);
                        },
                        Materialized.<String, WheelDataList, KeyValueStore<Bytes, byte[]>>as("wheel-data-aggregate-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<WheelDataList>())
                );

        logger.info("CarWheelDataProcessor initialized");

        KTable<String, CarWheelData> carWheelDataKTable = carDataKTable.join(
                wheelListKTable,
                CarWheelData::new
        );

        // filtert alle Cars anhand des Typen Brands heraus
        KTable<String, CarWheelData> carWheelDataBrandKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "BRAND".equals(value.getCarData().dType()),
                Materialized.as("car-wheel-data-brand-store")
        );

        KTable<String, CarWheelData> carWheelDataLineKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "LINE".equals(value.getCarData().dType()),
                Materialized.as("car-wheel-data-line-store")
        );

        KTable<String, CarWheelData> carWheelDataModelKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "MODEL".equals(value.getCarData().dType())
        );

        /*KTable<String, CarWheelData> lineByRefKTable = carWheelDataLineKTable
                .toStream()
                .filter((k, v) -> v != null && v.getCarData() != null && v.getCarData().ref() != null)
                .selectKey((k, v) -> v.getCarData().ref().toString())
                .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<CarWheelData>()))
                .reduce(
                        (aggValue, newValue) -> newValue,
                        Materialized.<String, CarWheelData, KeyValueStore<Bytes, byte[]>>as("car-wheel-line-by-ref-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<CarWheelData>())
                );*/

        KTable<String, CarWheelBrandLineData> carWheelBrandLineDataKTable = carWheelDataLineKTable.join(
                carWheelDataBrandKTable, v -> v.getCarData().ref().toString(),
                CarWheelBrandLineData::new,
                Materialized.with(Serdes.String(), new JsonSerde<CarWheelBrandLineData>())
        );

        /*KTable<String, CarWheelBrandLineData> carWheelLineBrandDataKTable = carWheelBrandLineDataKTable
                .toStream()
                .selectKey((k, v) -> v.getLineData().getCarData().ref().toString())
                .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<CarWheelBrandLineData>()))
                .reduce(
                        (aggValue, newValue) -> newValue,
                        Materialized.<String, CarWheelBrandLineData, KeyValueStore<Bytes, byte[]>>as("car-wheel-brand-line-by-ref-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<CarWheelBrandLineData>())
                );

        KTable<String, CarWheelBrandLineModelData> carWheelBrandLineModelDataKTable = carWheelLineBrandDataKTable.join(
                carWheelDataModelKTable,
                CarWheelBrandLineModelData::new
        );*/

        KStream<String, CarWheelBrandLineData> enrichedStream1 = carWheelBrandLineDataKTable.toStream();

        enrichedStream1.to("enrichedCarWheelBrand", Produced.with(Serdes.String(), new JsonSerde<CarWheelBrandLineData>()));


        return enrichedStream1;
    }
}
