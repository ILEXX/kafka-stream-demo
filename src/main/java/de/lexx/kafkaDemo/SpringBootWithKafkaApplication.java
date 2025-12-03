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

            /**
             * EXAMPLE 1
             *
             * Ebene 1: VW mit zwei Wheels
             * Ebene 2: Golf mit einem Wheel und Touran mit 3 Wheels
             * Ebene 3: Golf 7 mit einem Wheel und Golf 8 mit einem Wheel und Touran Sport mit zwei Wheels
             *
             * EXAMPLE 2
             *
             * Ebene 1: Audi mit einem Wheel
             * Ebene 2: nicht vorhanden
             * Ebene 3: Audi A3 mit einem Wheel
             *
             * EXAMPLE 3
             *
             * Ebene 1: nicht vorhanden
             * Ebene 2: Focus mit einem Wheel
             * Ebene 3: Focus MK4 mit einem Wheel
             *
             * EXAMPLE 4
             * Ebene 1: Opel
             * Ebene 2: Corsa mit einem Wheel
             * Ebene 3: nicht vorhanden
             *
             * EXAMPLE 5
             * Ebene 1: BMW ohne Wheels
             * Ebene 2: 3er mit einem Wheel
             * Ebene 3: 320er mit einem Wheel
             *
             * EXAMPLE 6
             * Ebene 1: Porsche mit einem Wheel
             * Ebene 2: 911 ohne Wheel
             * Ebene 3: 911 Carrera mit einem Wheel
             *
             * EXAMPLE 7
             * Ebene 1: Mercedes mit einem Wheel
             * Ebene 2: C-Klasse mit einem Wheel
             * Ebene 3: C200 ohne Wheel
             */

            //EXAMPLE 1
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb51a", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb51a", "BRAND", "VW", null));
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb52a", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb52a", "LINE", "Golf", "1cd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb52b", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb52b", "LINE", "Touran", "1cd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb53a", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb53a", "MODEL", "Golf 7", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52a"));
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb53b", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb53b", "MODEL", "Golf 8", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52a"));
            producerRegistry.getCarDataProducer().sendMessage("1cd3b8d3-9b51-4f3c-a38b-b652581bb53c", new CarData("1cd3b8d3-9b51-4f3c-a38b-b652581bb53c", "MODEL", "Touran Sport", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52b"));


            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb51a", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb51a", "pirelli BRAND VW", "1cd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            producerRegistry.getWheelDataProducer().sendMessage("2bd3b8d3-9b51-4f3c-a38b-b652581bb51a", new WheelData("2bd3b8d3-9b51-4f3c-a38b-b652581bb51a", "pirelli BRAND VW 2", "1cd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb52a", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb52a", "pirelli LINE Golf", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52a"));
            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb52b", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb52b", "pirelli LINE Touran", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52b"));
            producerRegistry.getWheelDataProducer().sendMessage("2bd3b8d3-9b51-4f3c-a38b-b652581bb52b", new WheelData("2bd3b8d3-9b51-4f3c-a38b-b652581bb52b", "pirelli LINE Touran 2", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52b"));
            producerRegistry.getWheelDataProducer().sendMessage("2cd3b8d3-9b51-4f3c-a38b-b652581bb52b", new WheelData("2cd3b8d3-9b51-4f3c-a38b-b652581bb52b", "pirelli LINE Touran 3", "1cd3b8d3-9b51-4f3c-a38b-b652581bb52b"));
            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb53a", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb53a", "pirelli MODEL Golf 7", "1cd3b8d3-9b51-4f3c-a38b-b652581bb53a"));
            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb53b", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb53b", "pirelli MODEL Golf 8", "1cd3b8d3-9b51-4f3c-a38b-b652581bb53b"));
            producerRegistry.getWheelDataProducer().sendMessage("2ad3b8d3-9b51-4f3c-a38b-b652581bb53c", new WheelData("2ad3b8d3-9b51-4f3c-a38b-b652581bb53c", "pirelli MODEL Touran", "1cd3b8d3-9b51-4f3c-a38b-b652581bb53c"));
            producerRegistry.getWheelDataProducer().sendMessage("2bd3b8d3-9b51-4f3c-a38b-b652581bb53c", new WheelData("2bd3b8d3-9b51-4f3c-a38b-b652581bb53c", "pirelli MODEL Touran 2", "1cd3b8d3-9b51-4f3c-a38b-b652581bb53c"));

            //EXAMPLE 2
            producerRegistry.getCarDataProducer().sendMessage("1dd3b8d3-9b51-4f3c-a38b-b652581bb51a", new CarData("1dd3b8d3-9b51-4f3c-a38b-b652581bb51a", "BRAND", "Audi", null));
            // gibts net
            //producerRegistry.getCarDataProducer().sendMessage("1dd3b8d3-9b51-4f3c-a38b-b652581bb52a", new CarData("1dd3b8d3-9b51-4f3c-a38b-b652581bb52a", "LINE", "A-Reihe", "1dd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            // gibts net ENDE
            producerRegistry.getCarDataProducer().sendMessage("1dd3b8d3-9b51-4f3c-a38b-b652581bb53a", new CarData("1dd3b8d3-9b51-4f3c-a38b-b652581bb53a", "MODEL", "A3", "1dd3b8d3-9b51-4f3c-a38b-b652581bb52a"));

            producerRegistry.getWheelDataProducer().sendMessage("2ae3b8d3-9b51-4f3c-a38b-b652581bb51a", new WheelData("2ae3b8d3-9b51-4f3c-a38b-b652581bb51a", "pirelli BRAND Audi", "1dd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
            producerRegistry.getWheelDataProducer().sendMessage("2ae3b8d3-9b51-4f3c-a38b-b652581bb52a", new WheelData("2ae3b8d3-9b51-4f3c-a38b-b652581bb52a", "pirelli LINE A-Reihe", "1dd3b8d3-9b51-4f3c-a38b-b652581bb52a"));
            producerRegistry.getWheelDataProducer().sendMessage("2ae3b8d3-9b51-4f3c-a38b-b652581bb53a", new WheelData("2ae3b8d3-9b51-4f3c-a38b-b652581bb53a", "pirelli MODEL A3", "1dd3b8d3-9b51-4f3c-a38b-b652581bb53a"));


            producerRegistry.getCarDataProducer().sendMessage("1dd3b8d3-9b51-4f3c-a38b-b652581bb52a", new CarData("1dd3b8d3-9b51-4f3c-a38b-b652581bb52a", "LINE", "A-Reihe", "1dd3b8d3-9b51-4f3c-a38b-b652581bb51a"));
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