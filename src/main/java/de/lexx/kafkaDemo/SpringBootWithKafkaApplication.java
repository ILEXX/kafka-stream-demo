package de.lexx.kafkaDemo;


import com.github.javafaker.Faker;
import de.lexx.kafkaDemo.modell.RoleData;
import de.lexx.kafkaDemo.modell.RoleProfilObject;
import de.lexx.kafkaDemo.modell.UserData;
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


    /*@Bean
    public CommandLineRunner loadTestRunner() {
        return args -> {
            Faker faker = Faker.instance(Locale.GERMAN);

            Thread userDataThread = new Thread(() -> {
                Random random = new Random();
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        UUID userId = selectRoleDataKey(random);
                        String name = faker.name().lastName();
                        String firstname = faker.name().firstName();
                        UserData userData = new UserData(userId,
                                name,
                                firstname,
                                faker.internet().safeEmailAddress(firstname + "." + name),
                                faker.phoneNumber().cellPhone(),
                                faker.phoneNumber().cellPhone(),
                                name + firstname.charAt(0)
                        );

                        producerRegistry.getUserDataProducer().sendMessage(userId.toString(), userData);

                        TimeUnit.SECONDS.sleep(random.nextInt(2, 5));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, "userData-producer");

            // one thread for roleData
            Thread roleDataThread = new Thread(() -> {
                Random random = new Random();
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        UUID userId = selectRoleDataKey(random);

                        RoleData roleData = new RoleData(userId, faker.internet().safeEmailAddress(), createRandomRoleProfileObjects(faker, random));
                        producerRegistry.getRoleDataProducer().sendMessage(userId.toString(), roleData);

                        TimeUnit.SECONDS.sleep(random.nextInt(3, 6));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, "roleData-producer");

            userDataThread.setDaemon(true);
            roleDataThread.setDaemon(true);
            userDataThread.start();
            roleDataThread.start();
        };
    }*/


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