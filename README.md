# User Behavior 로그 전처리 (Spark + Kafka + Neo4j)

Kafka에 적재된 웹 로그(JSON)를 Spark로 읽어 정제·세션 부여·URL 경로 집계를 수행하고, Neo4j에 사용자–URL 방문 관계를 적재하며 CSV(또는 확장 시 컬럼형 저장)로 내보내는 **학습·프로토타입** 프로젝트입니다.

- **참고 강의**: 이커머스 프로젝트로 배우는 NoSQL & 대용량 데이터 처리 — Apache Spark (실시간·배치)

## 파이프라인 개요

```mermaid
flowchart LR
  subgraph ingest [적재]
    P[UbLogProducerJob]
  end
  subgraph bus [메시지 버스]
    K[Kafka 토픽]
  end
  subgraph process [처리]
    S[UbLogPreprocessingJob / Spark]
  end
  subgraph sink [싱크]
    N[Neo4j]
    C[CSV 등]
  end
  P --> K --> S --> N
  S --> C
```

| 단계 | 역할 |
|------|------|
| Producer | `WebLog` JSON을 토픽으로 전송 (`batch.size`, `linger.ms` 등은 **프로듀서** 설정) |
| Spark | 배치로 Kafka에서 읽기 → 매핑·정제 → 세션(시간 간격) → 사용자 여정 집계 |
| Neo4j | `User`·`URL` 노드 및 `VISITED` 관계 MERGE |
| 파일 | 집계 결과 CSV (기본). 확장 시 Parquet·파티션 등은 코드 주석 예시 참고 |

## 사전 요구 사항

- JDK 11 이상 (Spark 3.4·Gradle과 호환; 17 사용 가능)
- **Kafka** (로컬: `localhost:9092` 가정). 토픽은 미리 만들거나 자동 생성 설정에 따름
- **Neo4j** (그래프 적재를 쓸 때). Bolt 기본 `7687`
- Windows: `gradlew.bat`, Unix: `./gradlew`

## 실행 방법

1. Kafka(및 Neo4j) 기동
2. 샘플 메시지 적재: `gradlew.bat runProducer` (또는 `./gradlew runProducer`)
3. Spark 배치 잡: `gradlew.bat runPreprocessing`

IDE에서는 `org.example.job.UbLogProducerJob`, `org.example.job.UbLogPreprocessingJob` 각각 실행해도 됩니다.

## 환경 변수 (`AppConfig`)

미설정 시 괄호 안이 기본값입니다. 민감 값은 Vault·클라우드 시크릿 등으로 주입하는 것을 권장합니다.

### Neo4j

| 변수 | 기본값 |
|------|--------|
| `NEO4J_BOLT_URL` | `bolt://localhost:7687` |
| `NEO4J_USER` | `neo4j` |
| `NEO4J_PASSWORD` | `neo4jPassword` |

### Kafka (Consumer / Spark 읽기)

| 변수 | 기본값 |
|------|--------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `ublog` |
| `KAFKA_GROUP_ID` | `ub_preprocessor` |
| `KAFKA_STARTING_OFFSETS` | `earliest` |

### Kafka Producer (`UbLogProducerJob`)

| 변수 | 기본값 | 설명 |
|------|--------|------|
| `KAFKA_PRODUCER_ACKS` | `1` | 내구성·지연 트레이드오프 (`all` / `1` / `0`) |
| `KAFKA_PRODUCER_LINGER_MS` | `5` | 배치 형성 대기(ms). 처리량↑ 시 소폭 증가 검토 |
| `KAFKA_PRODUCER_BATCH_SIZE` | `32768` | 배치 바이트 상한 |
| `KAFKA_PRODUCER_COMPRESSION_TYPE` | `lz4` | `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `KAFKA_PRODUCER_CLIENT_ID` | `ub-log-producer` | 브로커·모니터링에서 클라이언트 식별 |
| `PRODUCER_SAMPLE_COUNT` | `10` | 샘플 잡이 보내는 레코드 수 |

### 출력

| 변수 | 기본값 |
|------|--------|
| `CSV_OUTPUT_DIR` | `{작업 디렉터리}/output/userJourneys` |

## 패키지 구조 (요약)

- `org.example.job` — `UbLogPreprocessingJob`, `UbLogProducerJob`
- `org.example.config` — `AppConfig`
- `org.example.reader` — Spark용 `KafkaLogReader` (컨슈머)
- `org.example.producer` — `KafkaLogProducer` (Java 클라이언트 프로듀서)
- `org.example.processor` — `WebLogProcessor`
- `org.example.session` — `SessionManager` (세션·여정)
- `org.example.entity` — `WebLog`

프로덕션·클러스터 확장 시 참고용 주석은 `SessionManager`, `KafkaLogReader`, `UbLogPreprocessingJob`, `KafkaLogProducer`, `WebLogProcessor` 등에 있습니다.

---

## 대용량 처리 시 주안점

아래는 **이 레포를 실서비스 규모로 키울 때** 자주 보는 축입니다. 로컬 `local[*]` 단일 잡과는 목표가 다릅니다.

### Kafka

- **토픽 파티션 수**: 처리 병렬도 상한과 직결. 늘리는 것은 가능하지만 **키·순서 요구**와 함께 설계해야 함.
- **프로듀서**: `batch.size`, `linger.ms`, 압축, `acks`, (필요 시) 멱등·재시도. **처리량·지연·내구성** 트레이드오프.
- **컨슈머/Spark**: 읽기 병렬은 파티션·`minPartitions`·스트리밍 `maxOffsetsPerTrigger` 등과 연동. **브로커·디스크 I/O** 한계도 함께 봄.

### Spark

- **클러스터 모드**: `spark-submit` / YARN·Kubernetes 등으로 executor 수·메모리·코어 지정. 드라이버 OOM·셔플 디스크 부족을 사전에 방지.
- **셔플·스큐**: `userId` 등으로 집계할 때 특정 키에 데이터가 몰리면 **데이터 스큐**가 난다. Spark 3의 **AQE(Adaptive Query Execution)** 가 일부 셔플 파티션 병합·스큐 완화를 자동으로 돕지만, **근본적인 키 분포·업무 규칙**은 사람이 설계하는 경우가 많다.
- **리소스·셔플 파티션**: `spark.sql.shuffle.partitions`, 동적 할당 등은 데이터 규모에 맞게 조정.

### 싱크 (Neo4j·파일)

- **Neo4j**: 그래프 쓰기는 CPU·락·트랜잭션 한계가 있어, 대량 시 **배치 크기·적재 경로 분리·요약 후 적재** 등을 검토.
- **CSV**: 메타데이터·파트 파일 수 이슈가 있을 수 있어, 규모가 커지면 **Parquet/ORC + 파티션**(날짜·해시)이 일반적.

### 운영

- **모니터링**: Kafka lag, Spark UI, 싱크 지연, 실패 레코드(DLQ) 정책.
- **재처리**: 오프셋·idempotent sink·멱등 MERGE 전략.

---

## 파티션 전략 — Spark 클러스터가 “다 알아서” 해 주나?

**부분적으로만 그렇다**고 보는 것이 안전합니다.

| 영역 | 자동에 가까운 것 | 여전히 설계·튜닝이 필요한 것 |
|------|------------------|-----------------------------|
| **Spark SQL** | AQE로 셔플 파티션 조정, 일부 스큐 조인 완화(설정·버전에 따름) | 극단적 스큐, 비즈니스 키 설계, 명시적 `repartition` / salt |
| **클러스터 스케줄러** | Executor 배치·리소스 할당 | 잡이 요구하는 메모리·셔플·디스크 용량 자체는 잡 설계에 따름 |
| **Kafka** | 브로커가 파티션에 분배 | **파티션 개수**, **메시지 키**(같은 키 → 같은 파티션), 순서·병렬 상한 |
| **Producer** | 배치·압축으로 처리량 개선 | `linger.ms` / `batch.size` / `acks` 등 **의도적 튜닝** |

정리하면, **클러스터와 Spark 3의 AQE가 “실행·일부 최적화”를 돕지만**, **Kafka 파티션·메시지 키·토픽 용량**, **스큐 나는 키**, **싱크 병목**은 자동으로 사라지지 않습니다. 이 레포는 그 **처리 논리의 축약 모형**이고, 규모를 키울 때는 위 표의 오른쪽 열을 중심으로 검토하면 됩니다.

## 빌드

```text
gradlew.bat compileJava
gradlew.bat test
```
