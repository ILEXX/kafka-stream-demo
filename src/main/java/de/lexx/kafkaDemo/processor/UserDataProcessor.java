package de.lexx.kafkaDemo.processor;

import de.lexx.kafkaDemo.modell.*;
import de.lexx.kafkaDemo.modell.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

@Service
public class UserDataProcessor {

    private final Logger logger = LoggerFactory.getLogger(UserDataProcessor.class);

    @Bean
    public KStream<String, EnrichedUserData> processUserData(StreamsBuilder builder) {
        KTable<String, UserData> userData = builder.table("userData", Consumed.with(Serdes.String(), new JsonSerde<UserData>()), Materialized.as("user-data-store"));
        KTable<String, Standort> standort = builder.table("standortData", Consumed.with(Serdes.String(), new JsonSerde<Standort>()), Materialized.as("standort-data-store"));
        KStream<String, RoleData> roleData = builder.stream("roleData", Consumed.with(Serdes.String(), new JsonSerde<RoleData>()));

        Serde<UserDataWithStandort> UserDataWithStandortSerd = Serdes.serdeFrom(new JsonSerde<UserDataWithStandort>(), new JsonSerde<UserDataWithStandort>());
//        standort.toStream().selectKey((key, value) -> value.bezeichnung())

        KTable<String, UserDataWithStandort> userDataWithStandortKTable = userData.join(
                standort,
                UserData::standortNr,
                UserDataWithStandort::new,
                Materialized.with(Serdes.String(), UserDataWithStandortSerd)
        );


        KStream<String, EnrichedUserData> enrichedStream = roleData.join(
                userDataWithStandortKTable,
                EnrichedUserData::new,
                Joined.with(Serdes.String(), new JsonSerde<RoleData>(), new JsonSerde<UserDataWithStandort>())
        );

        enrichedStream.to("enrichedUserData", Produced.with(Serdes.String(), new JsonSerde<EnrichedUserData>()));
        
        return enrichedStream;
    }
}
