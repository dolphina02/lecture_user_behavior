package org.example.job;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.example.config.AppConfig;
import org.example.entity.WebLog;
import org.example.processor.WebLogProcessor;
import org.example.reader.KafkaLogReader;
import org.example.session.SessionManager;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;

public class UbLogPreprocessingJob {

    public static void main(String[] args) {

        /*
         * 프로덕션 배포 시: 보통 fat JAR + spark-submit (master/deploy-mode/리소스는 여기서 지정)
         * spark-submit --class org.example.job.UbLogPreprocessingJob \
         *   --master yarn --deploy-mode cluster \
         *   --num-executors 8 --executor-memory 8g --driver-memory 4g \
         *   build/libs/ub_preprocessing_spark-1.0-SNAPSHOT.jar
         */

        SessionManager sessionManager = new SessionManager();
        SparkSession spark = sessionManager.getSparkSession();

        String neo4jUrl = AppConfig.neo4jBoltUrl();
        String neo4jUser = AppConfig.neo4jUser();
        String neo4jPassword = AppConfig.neo4jPassword();

        spark.conf().set("spark.neo4j.bolt.url", neo4jUrl);
        spark.conf().set("spark.neo4j.bolt.user", neo4jUser);
        spark.conf().set("spark.neo4j.bolt.password", neo4jPassword);

        KafkaLogReader kafkaLogReader = new KafkaLogReader(spark);
        Dataset<String> kafkaData = kafkaLogReader.readFromKafka(
                AppConfig.kafkaTopic(),
                AppConfig.kafkaBootstrapServers(),
                AppConfig.kafkaGroupId(),
                AppConfig.kafkaStartingOffsets());

        WebLogProcessor webLogProcessor = new WebLogProcessor();
        Dataset<WebLog> logs = webLogProcessor.mapToWebLog(kafkaData);
        Dataset<WebLog> cleanLogs = webLogProcessor.cleanLogs(logs);

        cleanLogs.write()
                .format("org.neo4j.spark.DataSource")
                .mode("Overwrite")
                .option("url", neo4jUrl)
                .option("authentication.basic.username", neo4jUser)
                .option("authentication.basic.password", neo4jPassword)
                .option("query", "MERGE (u:User {userId: event.userId}) "
                        + "MERGE (url:URL {address: event.url}) "
                        + "MERGE (u)-[:VISITED {timestamp: event.timestamp}]->(url)")
                /*
                 * Neo4j 확장 예: 대량 적재 시 커넥터/클러스터 튜닝, 모드 변경, 또는 Kafka→전용 적재 서비스로 분리
                 * .mode("Append")
                 * .option("batch.size", "10000")
                 * .option("transaction.timeout", "60")
                 */
                .save();

        Dataset<Row> sessionizedLogs = sessionManager.assignSession(cleanLogs);
        Dataset<Row> userJourneys = sessionManager.analyzeUserJourney(sessionizedLogs);

        Dataset<Row> transformedUserJourneys = userJourneys
                .withColumn("url_path", concat_ws(",", col("url_path")));

        transformedUserJourneys.write()
                .option("header", "true")
                .mode("overwrite")
                .csv(AppConfig.csvOutputDir());
        /*
         * 산출물 확장 예: CSV 대신 컬럼형 포맷 + 파티션 (S3/HDFS 등 객체 스토리지 경로)
         * transformedUserJourneys
         *     .withColumn("event_date", to_date(col("some_ts_column")))  // 파티션 컬럼 예시
         *     .write()
         *     .partitionBy("event_date")
         *     .mode("overwrite")
         *     .parquet("s3a://bucket/warehouse/user_journeys");
         */

        spark.stop();
    }
}
