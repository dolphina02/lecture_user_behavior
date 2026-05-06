package org.example.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.config.AppConfig;
import org.example.entity.WebLog;

import java.util.Properties;

/**
 * 웹 로그(JSON)를 Kafka 토픽으로 보내는 프로듀서.
 * Spark 쪽 {@code KafkaLogReader}는 컨슈머 역할만 하므로, 실제 트래픽은 보통 이와 같은 프로듀서(별도 서비스)에서 발생한다.
 */
public class KafkaLogProducer implements AutoCloseable {

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public KafkaLogProducer() {
        this.producer = new KafkaProducer<>(buildProperties());
        this.topic = AppConfig.kafkaTopic();
    }

    public static Properties buildProperties() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.kafkaBootstrapServers());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, AppConfig.kafkaProducerClientId());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, AppConfig.kafkaProducerAcks());
        p.put(ProducerConfig.LINGER_MS_CONFIG, AppConfig.kafkaProducerLingerMs());
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, AppConfig.kafkaProducerBatchSize());
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, AppConfig.kafkaProducerCompressionType());
        /*
         * 대용량·프로덕션 튜닝 예 (필요 시 주석 해제):
         * p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 64L * 1024 * 1024);
         * p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
         * p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // 보통 acks=all 과 함께 사용
         * p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
         * p.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
         */
        return p;
    }

    /**
     * 파티션 일관성을 위해 userId(없으면 ipAddress)를 메시지 키로 사용한다.
     */
    public void send(WebLog log) throws JsonProcessingException {
        String key = log.getUserId() != null && !log.getUserId().isBlank()
                ? log.getUserId()
                : log.getIpAddress();
        String value = objectMapper.writeValueAsString(log);
        producer.send(new ProducerRecord<>(topic, key, value));
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }
}
