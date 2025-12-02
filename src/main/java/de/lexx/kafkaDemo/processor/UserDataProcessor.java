package de.lexx.kafkaDemo.processor;

import de.lexx.kafkaDemo.modell.EnrichedUserData;
import de.lexx.kafkaDemo.modell.RoleData;
import de.lexx.kafkaDemo.modell.UserData;
import de.lexx.kafkaDemo.modell.serde.JsonSerde;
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
        KStream<String, RoleData> roleData = builder.stream("roleData", Consumed.with(Serdes.String(), new JsonSerde<RoleData>()));
        logger.info("UserDataProcessor initialized");

        KStream<String, EnrichedUserData> enrichedStream = roleData.join(
                userData, 
                (roleDataValue, userDataValue) -> new EnrichedUserData(userDataValue, roleDataValue),
                Joined.with(Serdes.String(), new JsonSerde<RoleData>(), new JsonSerde<UserData>())
        );

        enrichedStream.to("enrichedUserData", Produced.with(Serdes.String(), new JsonSerde<EnrichedUserData>()));
        
        return enrichedStream;
    }
}
