package de.lexx.kafkaDemo;


import com.github.javafaker.Faker;
import de.lexx.kafkaDemo.modell.*;
import de.lexx.kafkaDemo.processor.UserDataProcessor;
import de.lexx.kafkaDemo.producer.ProducerRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.*;
import java.util.concurrent.TimeUnit;


@SpringBootApplication
@EnableKafkaStreams
public class SpringBootWithKafkaApplication {
    private static final int MIN_ROLE_PROFILES = 1;
    private static final int MAX_ROLE_PROFILES = 5;
    private static final String OBJECT_REGEX_PATTERN = "30[12][a-d]";
    private static final String PROFILE_REGEX_PATTERN = "r[01]\\d{2}";
    private static final float NEW_USER_ID_PROBABILITY = 0.2f;

    private final Logger logger = LoggerFactory.getLogger(SpringBootWithKafkaApplication.class);


    private final ProducerRegistry producerRegistry;
    private final List<UUID> usedUserids = new ArrayList<>();


    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(SpringBootWithKafkaApplication.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        application.run(args);

    }

    @Bean
    public NewTopic userDataTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("retention.ms", "1000000");
        props.put("cleanup.policy", "compact");
        return new NewTopic("userData", 6, (short) 1).configs(props);
    }

    @Bean
    public NewTopic roleDataTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("retention.ms", "1000000");
        props.put("cleanup.policy", "compact");
        return new NewTopic("roleData", 6, (short) 1).configs(props);
    }

    @Bean
    public NewTopic carDataTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("retention.ms", "1000000");
        props.put("cleanup.policy", "compact");
        return new NewTopic("carData", 6, (short) 1).configs(props);
    }

    @Bean
    public NewTopic wheelDataTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("retention.ms", "1000000");
        props.put("cleanup.policy", "compact");
        return new NewTopic("wheelData", 6, (short) 1).configs(props);
    }

//    @Bean
//    public NewTopic enrichedUserDataTopic() {
//        Map<String, String> props = new HashMap<>();
//        props.put("retention.ms", "1000000");
//        props.put("cleanup.policy", "compact");
//        return new NewTopic("enrichedUserData", 6, (short) 1).configs(props);
//    }


    @Bean
    public CommandLineRunner loadTestRunner() {
        return args -> {
            producerRegistry.getCarDataProducer().sendMessage("4cd3b8d3-9b51-4f3c-a38b-b652581bb56a", new CarData("4cd3b8d3-9b51-4f3c-a38b-b652581bb56a", "BRAND", "VW", null));
            producerRegistry.getCarDataProducer().sendMessage("4cd3b8d3-9b51-4f3c-a38b-b652581bb56b", new CarData("4cd3b8d3-9b51-4f3c-a38b-b652581bb56b", "LINE", "Golf", "4cd3b8d3-9b51-4f3c-a38b-b652581bb56a"));
            producerRegistry.getCarDataProducer().sendMessage("4cd3b8d3-9b51-4f3c-a38b-b652581bb56c", new CarData("4cd3b8d3-9b51-4f3c-a38b-b652581bb56c", "MODEL", "Golf 7", "4cd3b8d3-9b51-4f3c-a38b-b652581bb56b"));


            producerRegistry.getWheelDataProducer().sendMessage("5cd3b8d3-9b51-4f3c-a38b-b652581bb56a", new WheelData("5cd3b8d3-9b51-4f3c-a38b-b652581bb56a", "pirelli", "4cd3b8d3-9b51-4f3c-a38b-b652581bb56a"));
            producerRegistry.getWheelDataProducer().sendMessage("5cd3b8d3-9b51-4f3c-a38b-b652581bb56b", new WheelData("5cd3b8d3-9b51-4f3c-a38b-b652581bb56b", "pirelli extreme", "4cd3b8d3-9b51-4f3c-a38b-b652581bb56b"));
            producerRegistry.getWheelDataProducer().sendMessage("5cd3b8d3-9b51-4f3c-a38b-b652581bb56c", new WheelData("5cd3b8d3-9b51-4f3c-a38b-b652581bb56c", "pirelli extreme 107", "4cd3b8d3-9b51-4f3c-a38b-b652581bb56c"));
                    };
    }


    private List<RoleProfilObject> createRandomRoleProfileObjects(Faker faker, Random random) {
        int roleProfileCount = random.nextInt(MAX_ROLE_PROFILES - MIN_ROLE_PROFILES + 1) + MIN_ROLE_PROFILES;
        List<RoleProfilObject> roleProfilObjects = new ArrayList<>(roleProfileCount);

        for (int i = 0; i < roleProfileCount; i++) {
            String object = faker.regexify(OBJECT_REGEX_PATTERN);
            String profil = faker.regexify(PROFILE_REGEX_PATTERN);
            roleProfilObjects.add(new RoleProfilObject(object, profil));
        }

        return roleProfilObjects;
    }

    private synchronized UUID selectRoleDataKey(Random random) {
        boolean canUseExistingUserId = !usedUserids.isEmpty();
        boolean useExistingUserId = canUseExistingUserId && random.nextFloat() > NEW_USER_ID_PROBABILITY;

        if (useExistingUserId) {
            int randomIndex = random.nextInt(usedUserids.size());
            UUID uuid = usedUserids.get(randomIndex);
            logger.info("Using existing userId {}", uuid);
            return uuid;
        }

        UUID uuid = UUID.randomUUID();
        usedUserids.add(uuid);
        return uuid;
    }

    @Autowired
    SpringBootWithKafkaApplication(ProducerRegistry producerRegistry) {
        this.producerRegistry = producerRegistry;
    }

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

}