package org.example.reader;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;

/** Spark 배치/스트림에서 Kafka를 읽는 쪽(컨슈머). 적재는 {@link org.example.producer.KafkaLogProducer} 등 프로듀서가 담당한다. */
public class KafkaLogReader {

    private final SparkSession spark;

    public KafkaLogReader(SparkSession spark) {
        this.spark = spark;
    }

    public Dataset<String> readFromKafka(
            String topic,
            String bootstrapServers,
            String groupId,
            String startingOffsets) {
        return spark
                .read()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("subscribe", topic)
                .option("group.id", groupId)
                .option("startingOffsets", startingOffsets)
                /*
                 * 배치 확장 예: 읽기 구간을 명시해 잡을 나누거나 재처리할 때
                 * .option("endingOffsets", "latest")
                 * // 또는 토픽·파티션별 JSON:
                 * // .option("startingOffsets", "{\"ublog\":{\"0\":1000,\"1\":2000}}")
                 * // .option("endingOffsets", "{\"ublog\":{\"0\":1500,\"1\":2500}}")
                 *
                 * 메시지 폭증·실시간: Structured Streaming + checkpoint (별도 파이프라인)
                 * Dataset<Row> stream = spark.readStream()
                 *     .format("kafka")
                 *     .option("kafka.bootstrap.servers", bootstrapServers)
                 *     .option("subscribe", topic)
                 *     .option("startingOffsets", "latest")
                 *     .load();
                 * // stream.writeStream().foreachBatch(...).option("checkpointLocation", "hdfs://.../ckpt").start();
                 */
                .load()
                .selectExpr("CAST(value AS STRING)")
                .as(Encoders.STRING());
    }
}
