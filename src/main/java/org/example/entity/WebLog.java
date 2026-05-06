package org.example.entity;

import lombok.Data;

import java.sql.Timestamp;

@Data
public class WebLog {
    private String ipAddress;
    private String url;
    private Timestamp timestamp;
    private String userId;
    /** 원본 로그에 있을 수 있는 세션 식별자. 파이프라인의 계산 세션 ID는 {@code SessionManager#assignSession} 결과 컬럼을 따른다. */
    private String sessionId;
}
