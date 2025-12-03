package de.lexx.kafkaDemo.processor;

import de.lexx.kafkaDemo.modell.*;
import de.lexx.kafkaDemo.modell.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serde;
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
    public KStream<String, CarWheelBrandLineModelData> processCarWheelData(StreamsBuilder builder) {
        KTable<String, CarData> carDataKTable = builder.table(
                "carData",
                Consumed.with(Serdes.String(), new JsonSerde<CarData>()),
                Materialized.as("car-data-store-raw")
        );

        KTable<String, WheelData> wheelDataKTable = builder.table(
                "wheelData",
                Consumed.with(Serdes.String(), new JsonSerde<WheelData>()),
                Materialized.as("wheel-data-store-raw")
        );

        Serde<CarWheelData> carWheelDataSerde = Serdes.serdeFrom(new JsonSerde<CarWheelData>(), new JsonSerde<CarWheelData>());

        // Konvertiere KTable -> KStream, re-key auf carRef und aggregiere immutabel
        KTable<String, WheelDataList> wheelListKTable = wheelDataKTable
                .toStream()
                .selectKey((key, value) -> value.carRef())
                .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<WheelData>()))
                .aggregate(
                        WheelDataList::new,
                        (String aggKey, WheelData value, WheelDataList aggregate) -> {
                            // nicht-mutierende Aggregation: neues WheelDataList-Objekt zurückgeben
                            List<WheelData> copy = new ArrayList<>(aggregate.getItems());
                            copy.add(value);
                            return new WheelDataList(copy);
                        },
                        Materialized.<String, WheelDataList, KeyValueStore<Bytes, byte[]>>as("wheel-data-aggregated-list-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<WheelDataList>())
                );

        logger.info("CarWheelDataProcessor initialized");

        KTable<String, CarWheelData> carWheelDataKTable = carDataKTable.join(
                wheelListKTable,
                CarWheelData::new,
                Materialized.with(Serdes.String(), carWheelDataSerde)
        );

        // filtert alle Cars anhand des Typen Brands heraus
        KTable<String, CarWheelData> carWheelDataBrandKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "BRAND".equals(value.getCarData().dType())
        );

        KTable<String, CarWheelData> carWheelDataLineKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "LINE".equals(value.getCarData().dType())
        );

        KTable<String, CarWheelData> carWheelDataModelKTable = carWheelDataKTable.filter(
                (String key, CarWheelData value) ->
                        value != null
                                && value.getCarData() != null
                                && "MODEL".equals(value.getCarData().dType())
        );

        KTable<String, CarWheelBrandLineData> carWheelBrandLineDataKTable = carWheelDataLineKTable.join(
                carWheelDataBrandKTable, v -> v.getCarData().ref(),
                CarWheelBrandLineData::new,
                Materialized.with(Serdes.String(), new JsonSerde<CarWheelBrandLineData>())
        );

        KTable<String, CarWheelBrandLineModelData> carWheelBrandLineModelDataKTable = carWheelDataModelKTable.join(
                carWheelBrandLineDataKTable, v -> v.getCarData().ref(),
                CarWheelBrandLineModelData::new,
                Materialized.with(Serdes.String(), new JsonSerde<CarWheelBrandLineModelData>())
        );

        KStream<String, CarWheelBrandLineModelData> enrichedStream1 = carWheelBrandLineModelDataKTable.toStream();

        enrichedStream1.to("enrichedCarWheelBrand", Produced.with(Serdes.String(), new JsonSerde<CarWheelBrandLineModelData>()));


        return enrichedStream1;
    }
}
