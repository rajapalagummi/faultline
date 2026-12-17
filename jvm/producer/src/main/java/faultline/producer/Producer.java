package faultline.producer;

import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public final class Producer {

    private Producer() {}

    static Map<String, String> parse(String[] args) {
        Map<String, String> out = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            out.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        return out;
    }

    static Properties config(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "131072");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "300000");
        return p;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = parse(args);
        String topic = a.get("topic");
        long rate = Long.parseLong(a.getOrDefault("rate", "0"));
        AtomicLong failed = new AtomicLong();
        long sent = 0;
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config(a.get("bootstrap")));
                BufferedReader in = Files.newBufferedReader(Path.of(a.get("input")))) {
            String line;
            while ((line = in.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                int tab = line.indexOf('\t');
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(topic, line.substring(0, tab), line.substring(tab + 1));
                producer.send(record, (meta, error) -> {
                    if (error != null) {
                        failed.incrementAndGet();
                    }
                });
                sent++;
                if (rate > 0) {
                    long ahead = sent * 1_000_000_000L / rate - (System.nanoTime() - start);
                    if (ahead > 1_000_000L) {
                        Thread.sleep(ahead / 1_000_000L);
                    }
                }
            }
            producer.flush();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        System.out.printf(
                Locale.ROOT,
                "{\"sent\": %d, \"failed\": %d, \"seconds\": %.2f, \"events_per_second\": %.0f}%n",
                sent, failed.get(), seconds, sent / seconds);
        System.exit(failed.get() == 0 ? 0 : 1);
    }
}
