package org.example.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.example.entity.WebLog;

public class WebLogProcessor {

    public Dataset<WebLog> cleanLogs(Dataset<WebLog> logs) {
        // WebLog 데이터 전처리 (예: 상태 코드 200 필터링)
        return logs.filter((FilterFunction<WebLog>) log -> log.getTimestamp() != null);
    }

    public Dataset<WebLog> mapToWebLog(Dataset<String> kafkaData) {
        // Kafka에서 받은 JSON 데이터를 WebLog 클래스로 변환
        /*
         * 프로덕션 확장 예: 파싱 실패 레코드 분리 (flatMap, mapPartitions, DLQ 토픽 등)
         * try {
         *     return objectMapper.readValue(record, WebLog.class);
         * } catch (Exception e) {
         *     // 로그·메트릭; 실패 행은 별도 Dataset 또는 토픽으로 적재 후 filter(Objects::nonNull)
         *     return null;
         * }
         */
        return kafkaData.map((MapFunction<String, WebLog>) record -> {
            ObjectMapper objectMapper = new ObjectMapper();
            return objectMapper.readValue(record, WebLog.class);
        }, Encoders.bean(WebLog.class));
    }
}