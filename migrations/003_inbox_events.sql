-- inbox: 받은 요청 이벤트 1건 = 행 1개. 키 = 요청 헤더 id (백엔드 outbox_event_id)
-- 같은 offset 재수신과 백엔드 쪽 재발행(offset이 다름)을 같은 id로 거른다. 요청 행과 같은 트랜잭션에 쓴다
CREATE TABLE inbox_events (
  event_id         CHAR(36)      NOT NULL,
  inference_id     CHAR(36)      NOT NULL,       -- 이 이벤트로 만든 요청 (메시지 오류면 요청 행 없이 완료만)
  kafka_topic      VARCHAR(255)  NOT NULL,
  kafka_partition  INT           NOT NULL,
  kafka_offset     BIGINT        NOT NULL,       -- 처음 받은 위치
  received_at      DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

  PRIMARY KEY (event_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci;
