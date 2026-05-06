package org.example.job;

import org.example.config.AppConfig;
import org.example.entity.WebLog;
import org.example.producer.KafkaLogProducer;

import java.sql.Timestamp;

/**
 * 샘플 WebLog를 Kafka에 적재하는 실행 진입점. 로컬에서 Spark 배치 잡 전에 토픽을 채울 때 사용한다.
 */
public class UbLogProducerJob {

    public static void main(String[] args) throws Exception {
        int n = AppConfig.producerSampleCount();
        try (KafkaLogProducer producer = new KafkaLogProducer()) {
            for (int i = 0; i < n; i++) {
                producer.send(sampleWebLog(i));
            }
            producer.flush();
        }
    }

    private static WebLog sampleWebLog(int i) {
        WebLog log = new WebLog();
        log.setIpAddress("192.168.0." + (i % 255 + 1));
        log.setUrl("/product/item-" + i);
        log.setTimestamp(new Timestamp(System.currentTimeMillis()));
        log.setUserId("user-" + (i % 3));
        return log;
    }
}
