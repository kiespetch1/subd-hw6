package ru.cu;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        System.out.println("Запуск: " + config);

        Topology topology = buildTopology(config);
        System.out.println(topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, switch (config.guarantee()) {
            case "exactly_once" -> StreamsConfig.EXACTLY_ONCE_V2;
            case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
            default -> throw new IllegalArgumentException("Неизвестная гарантия: " + config.guarantee());
        });
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG), "2");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10000);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        return props;
    }

    private static final Duration HORIZON = Duration.ofSeconds(60);
    private static final String SEEN = "seen";
    private static final String BALANCES = "account-balances";
    private static final String LEDGER_SINK = "write-ledger";
    private static final String DUPLICATE_SINK = "write-duplicates";

    static Topology buildTopology(Config config) {
        Topology topology = new Topology();
        topology.addSource("transfers", config.inputTopic())
                .addProcessor("deduplicate", Deduplicate::new, "transfers")
                .addStateStore(Stores.windowStoreBuilder(
                        Stores.persistentWindowStore(SEEN, HORIZON.multipliedBy(2), HORIZON, false),
                        Serdes.String(), Serdes.Long()), "deduplicate")
                .addSink(DUPLICATE_SINK, config.duplicatesTopic(), "deduplicate")
                .addSink(LEDGER_SINK, config.ledgerTopic(), "deduplicate");

        topology.addSource("postings", config.ledgerTopic())
                .addProcessor("sum", UpdateBalance::new, "postings")
                .addStateStore(Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(BALANCES), Serdes.String(), Serdes.Long()), "sum")
                .addSink("write-balances", config.balancesTopic(), "sum");
        return topology;
    }

    static class Deduplicate extends ContextualProcessor<String, String, String, String> {
        private WindowStore<String, Long> seen;

        @Override
        public void init(ProcessorContext<String, String> context) {
            super.init(context);
            seen = context.getStateStore(SEEN);
        }

        @Override
        public void process(Record<String, String> transfer) {
            long timestamp = transfer.timestamp();
            try (var matches = seen.fetch(transfer.key(), Math.max(0, timestamp - HORIZON.toMillis()), timestamp)) {
                if (matches.hasNext()) {
                    context().forward(transfer, DUPLICATE_SINK);
                    return;
                }
            }

            seen.put(transfer.key(), timestamp, timestamp);
            String[] fields = transfer.value().split(" ");
            String id = transfer.key();
            context().forward(new Record<>(fields[0], id + " -" + fields[2], timestamp), LEDGER_SINK);
            context().forward(new Record<>(fields[1], id + " +" + fields[2], timestamp), LEDGER_SINK);
        }
    }

    static class UpdateBalance extends ContextualProcessor<String, String, String, String> {
        private KeyValueStore<String, Long> balances;

        @Override
        public void init(ProcessorContext<String, String> context) {
            super.init(context);
            balances = context.getStateStore(BALANCES);
        }

        @Override
        public void process(Record<String, String> posting) {
            String value = posting.value();
            long amount = Long.parseLong(value.substring(value.indexOf(' ') + 1));
            Long previous = balances.get(posting.key());
            long balance = (previous == null ? 0L : previous) + amount;
            balances.put(posting.key(), balance);
            context().forward(posting.withValue(Long.toString(balance)));
        }
    }
}
