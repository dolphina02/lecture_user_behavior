package org.example.config;

import java.nio.file.Paths;

public final class AppConfig {

    private AppConfig() {
    }

    public static String neo4jBoltUrl() {
        return env("NEO4J_BOLT_URL", "bolt://localhost:7687");
    }

    public static String neo4jUser() {
        return env("NEO4J_USER", "neo4j");
    }

    public static String neo4jPassword() {
        return env("NEO4J_PASSWORD", "neo4jPassword");
    }

    public static String kafkaBootstrapServers() {
        return env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    public static String kafkaTopic() {
        return env("KAFKA_TOPIC", "ublog");
    }

    public static String kafkaGroupId() {
        return env("KAFKA_GROUP_ID", "ub_preprocessor");
    }

    public static String kafkaStartingOffsets() {
        return env("KAFKA_STARTING_OFFSETS", "earliest");
    }

    /** Producer: {@code all} | {@code 1} | {@code 0} — 대용량·내구성은 보통 {@code all} 또는 {@code 1}. */
    public static String kafkaProducerAcks() {
        return env("KAFKA_PRODUCER_ACKS", "1");
    }

    /** Producer: 배치를 채우기 위해 대기하는 최대 시간(ms). 처리량 올리려면 소량 증가(예: 5~20). */
    public static int kafkaProducerLingerMs() {
        return envInt("KAFKA_PRODUCER_LINGER_MS", 5);
    }

    /** Producer: 배치당 바이트 상한 ({@code batch.size}). */
    public static int kafkaProducerBatchSize() {
        return envInt("KAFKA_PRODUCER_BATCH_SIZE", 32_768);
    }

    /** Producer: {@code none}, {@code gzip}, {@code snappy}, {@code lz4}, {@code zstd} */
    public static String kafkaProducerCompressionType() {
        return env("KAFKA_PRODUCER_COMPRESSION_TYPE", "lz4");
    }

    public static String kafkaProducerClientId() {
        return env("KAFKA_PRODUCER_CLIENT_ID", "ub-log-producer");
    }

    /**
     * CSV 출력 디렉터리. {@code CSV_OUTPUT_DIR} 환경 변수가 없으면 {@code user.dir/output/userJourneys} 를 사용한다.
     */
    public static String csvOutputDir() {
        String override = System.getenv("CSV_OUTPUT_DIR");
        if (override != null && !override.isBlank()) {
            return override.trim();
        }
        return Paths.get(System.getProperty("user.dir"), "output", "userJourneys").toString();
    }

    private static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? defaultValue : v.trim();
    }

    private static int envInt(String key, int defaultValue) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public static int producerSampleCount() {
        return envInt("PRODUCER_SAMPLE_COUNT", 10);
    }

    /*
     * 확장 시 환경 변수 예 (코드에서 읽도록 메서드를 추가하면 됨):
     *
     * SPARK_MASTER — SessionManager 대신 외부에서 SparkSession을 만들 때 yarn / k8s URL
     * S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY — Parquet 등 객체 스토리지 출력
     * NEO4J_MAX_CONNECTION_LIFETIME — 드라이버/커넥터 타임아웃(ms), 배치 크기와 함께 튜닝
     *
     * 민감 정보는 Vault·클라우드 시크릿 매니저에서 주입하고, 로그에 노출하지 않는다.
     */
}
