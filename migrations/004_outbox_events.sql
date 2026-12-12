-- outbox: 완료 메시지 1건 = 행 1개. 상태 변경과 같은 트랜잭션에 쓰고 Debezium(MySQL binlog → EventRouter)이 발행한다
-- outbox_event_id = inference_id → Kafka 헤더 id (백엔드 inbox 키). aggregate_id → Kafka 키, topic → 보낼 토픽
-- payload는 받은 그대로 보내도록 JSON 컬럼이 아니라 텍스트 (JSON 컬럼은 키 순서·공백을 바꾼다)
CREATE TABLE outbox_events (
  outbox_event_id  CHAR(36)      NOT NULL,
  aggregate_id     VARCHAR(36)   NULL,           -- record_card_id. 없으면 키 없이 발행
  topic            VARCHAR(255)  NOT NULL,
  payload          MEDIUMTEXT    NOT NULL,
  created_at       DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

  PRIMARY KEY (outbox_event_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci;
