package de.lexx.kafkaDemo;


import com.github.javafaker.Faker;
import de.lexx.kafkaDemo.modell.RoleData;
import de.lexx.kafkaDemo.modell.RoleProfilObject;
import de.lexx.kafkaDemo.modell.Standort;
import de.lexx.kafkaDemo.modell.UserData;
import de.lexx.kafkaDemo.producer.ProducerRegistry;
import org.apache.kafka.clients.admin.NewTopic;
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
    private static final Faker faker  = Faker.instance(Locale.GERMAN);;

    private final Logger logger = LoggerFactory.getLogger(SpringBootWithKafkaApplication.class);


    private final ProducerRegistry producerRegistry;
    private final List<UUID> usedUserids = new ArrayList<>();
    private final List<Integer> usedStandortNr = List.of(1, 2, 3, 4, 5);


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
    public NewTopic standortDataTopic() {
        Map<String, String> props = new HashMap<>();
        props.put("retention.ms", "1000000");
        props.put("cleanup.policy", "compact");
        return new NewTopic("standortData", 6, (short) 1).configs(props);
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
                                name + firstname.charAt(0),
                                selectStandortNr(random)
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

            Thread standortDataThread = new Thread(() -> {
                Random random = new Random();
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        String standortNr = selectStandortNr(random);
                        Standort standort = new Standort(standortNr, faker.address().city());
                        TimeUnit.MILLISECONDS.sleep(500);
                        producerRegistry.getStandortProducer().sendMessage(standortNr, standort);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, "roleData-producer");

            userDataThread.setDaemon(true);
            roleDataThread.setDaemon(true);
            standortDataThread.setDaemon(true);
            userDataThread.start();
            roleDataThread.start();
            standortDataThread.start();


            TimeUnit.SECONDS.sleep(5);
            standortDataThread.interrupt();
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

    private synchronized String selectStandortNr(Random random) {
            int randomIndex = random.nextInt(usedStandortNr.size());
            Integer standort = usedStandortNr.get(randomIndex);
            return standort.toString();
    }

    @Autowired
    SpringBootWithKafkaApplication(ProducerRegistry producerRegistry) {
        this.producerRegistry = producerRegistry;
    }

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

}