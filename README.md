# Yi-Rang MQ

**레거시 임베디드 환경을 위한 경량 메시지 큐 데몬**

[![C++23](https://img.shields.io/badge/C%2B%2B-23-blue.svg)](https://en.cppreference.com/w/cpp/23)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

---

## 무엇인가

Yi-Rang MQ는 **파일 시스템만으로 동작하는 메시지 큐 데몬**입니다. 프로세스 간 통신을 TCP/IP 없이 디렉터리에 JSON 파일을 주고받는 방식으로 처리하고, 메시지의 상태(대기 / 처리 중 / 재시도 / 격리)는 SQLite 또는 파일 시스템에 영속화합니다.

SQS의 사용 모델 — 발행, 소비, 가시성 타임아웃, 재시도, 데드레터 큐 — 를 그대로 가져오면서, 브로커 프로세스 하나와 JSON 설정 파일 하나로 끝나도록 만들었습니다.

```
핵심 바이너리 3개(데몬 1 + CLI 2) · 추가 공유 라이브러리 0개(SQLite·lz4는 정적 링크) · 네트워크 포트 0개
```

## 왜 필요한가

산업용 장비나 레거시 임베디드 시스템에서 프로세스가 셋을 넘어가면 IPC는 빠르게 스파게티가 됩니다. 그런데 RabbitMQ나 Kafka를 붙이자니 브로커가 장비보다 무겁고, JVM이나 Erlang 런타임을 올릴 수 없는 환경도 여전히 많습니다. TCP/IP 스택 자체가 없는 장비도 있습니다.

그래서 직접 만들게 됩니다. "디렉터리에 파일을 떨궈서 큐로 쓰면 되지 않나?" — 만들 수 있습니다. 문제는 그 다음입니다.

- 소비자가 파일을 집어 든 채로 전원이 끊기면?
- 두 소비자가 같은 파일을 동시에 집으면?
- 몇 번 실패하면 포기해야 하나?
- 포기한 메시지는 어디에 쌓이나?

Yi-Rang MQ는 이 네 가지에 답하기 위한 최소한의 장치만 갖췄습니다.

| 문제 | 해결 방식 |
|------|-----------|
| 네트워크 스택 없음 | 파일 기반 Mailbox IPC — 소켓·포트·방화벽 설정 없음 |
| 저사양 디바이스 | SQLite 또는 순수 파일 시스템, C/C++ 런타임 외 공유 라이브러리 의존 없음 |
| 전원 차단 / 재시작 | Lease 만료 자동 회수 + 지수 백오프 재시도 + DLQ 격리 |
| 중복 처리 위험 | Lease 토큰 검증(fencing) — 만료된 소유권의 확정은 거부 |
| 복잡한 브로커 설정 | JSON 설정 파일 하나, 즉시 기동 |
| 현장 디버깅 | `ls`와 `cat`으로 메시지와 상태를 직접 확인 |

---

## 시스템 구성

```mermaid
flowchart LR
    subgraph apps["애플리케이션 프로세스"]
        P["Publisher<br/>센서 · 게이트웨이"]
        C1["Consumer worker-01"]
        C2["Consumer worker-02"]
        OP["운영 도구"]
    end

    subgraph ipc["ipc/ — 통신 채널 (파일)"]
        REQ["requests/<br/>{requestId}.json"]
        RES["responses/{clientId}/<br/>{requestId}.json"]
        DEAD["dead/<br/>거부·기한초과 격리"]
    end

    subgraph daemon["MainMQ 데몬"]
        MH["MailboxHandler<br/>요청 처리"]
        QM["QueueManager<br/>lease · retry · ttl 스윕"]
        VAL["MessageValidator<br/>큐별 스키마"]
    end

    subgraph store["저장소 (택 1)"]
        SQ["SQLite"]
        FS["FileSystem"]
        HY["Hybrid"]
    end

    P --> REQ
    C1 --> REQ
    C2 --> REQ
    OP --> REQ
    REQ --> MH
    MH --> VAL
    MH --> RES
    MH -.거부.-> DEAD
    RES --> P
    RES --> C1
    RES --> C2
    RES --> OP
    MH <--> SQ
    QM <--> SQ
```

네트워크 요소가 하나도 없습니다. 참여자 전원이 같은 디렉터리 트리를 보는 것이 통신의 전부입니다.

---

## 동작 방식

### 1. 요청 한 번의 실제 왕복

모든 명령이 동일한 경로를 지납니다. 쓰기는 양방향 모두 `임시파일 → fsync → rename → 부모 디렉터리 fsync` 순서이므로, 어느 시점에 전원이 끊겨도 반쯤 쓰인 파일이 상대에게 보이지 않습니다.

```mermaid
sequenceDiagram
    autonumber
    participant App as 애플리케이션
    participant Req as ipc/requests/
    participant MQ as MainMQ
    participant Res as ipc/responses/{clientId}/

    App->>Req: {requestId}.json.tmp 쓰기 → fsync → rename
    Note over Req: 원자적 쓰기 — 부분 기록된 파일은<br/>절대 노출되지 않는다
    MQ->>Req: 디렉터리 스캔 (pollIntervalMs, 기본 100ms)
    Note over MQ: FolderWatcher(efsw)가 켜져 있으면<br/>이벤트로 스캔을 앞당긴다
    MQ->>MQ: processing/ 으로 이동 후 파싱
    MQ->>MQ: 명령 처리 (백엔드 트랜잭션)
    MQ->>Res: {requestId}.json 원자적 쓰기
    App->>Res: 50ms 간격 폴링
    Res-->>App: 응답 JSON
    App->>Res: 읽은 응답 파일 즉시 삭제
```

응답 봉투는 성공과 실패의 형태가 다릅니다.

```json
// 성공 — error 키가 없다
{ "requestId": "3F2A-...", "ok": true,  "data": { "messageId": "...", "messageKey": "msg:telemetry:..." } }

// 실패 — data 키가 없다
{ "requestId": "3F2A-...", "ok": false, "error": { "code": "ERR_VALIDATION_FAILED", "message": "field 'deviceId' is required" } }
```

### 2. 발행과 소비 확정

```mermaid
sequenceDiagram
    autonumber
    participant Pub as Publisher
    participant MQ as MainMQ
    participant B as Backend
    participant Con as Consumer worker-01

    Pub->>MQ: publish { queue, message, priority, targetConsumerId }
    MQ->>MQ: 큐 스키마 검증 (등록된 큐만)
    MQ->>B: enqueue — state = ready
    MQ-->>Pub: ok, messageId, messageKey

    Con->>MQ: consume_next { queue, consumerId, visibilityTimeoutSec }
    MQ->>B: lease_next
    B-->>MQ: state = inflight, leaseUntil = now + timeout
    MQ-->>Con: message{ messageKey, payload, attempt } + lease{ leaseId, leaseUntil }

    Note over Con: 업무 처리

    Con->>MQ: ack { messageKey, leaseId, consumerId }
    MQ->>B: 소유권 검증 후 삭제
    MQ-->>Con: ok
```

큐가 비어 있을 때 `consume_next`는 **오류가 아니라** `ok: true` + `data.message: null`을 돌려줍니다. 롱폴링이 없으므로 소비자는 자체 폴링 루프를 돕니다.

### 3. 소비자 장애와 자동 복구 — 실무에서 가장 중요한 경로

소비자가 메시지를 물고 죽어도 메시지는 사라지지 않습니다. 데몬의 스윕 워커가 만료된 lease를 회수해 다른 소비자에게 재배달합니다. 뒤늦게 되살아난 소비자가 옛 lease로 확정을 시도하면 **거부**되므로, 같은 작업이 두 번 반영되지 않습니다.

```mermaid
sequenceDiagram
    autonumber
    participant A as worker-01
    participant MQ as MainMQ
    participant SW as QueueManager 스윕
    participant B as worker-02

    A->>MQ: consume_next (visibilityTimeoutSec = 2)
    MQ-->>A: messageKey, leaseId=L1, attempt=1
    Note over A: 처리 중 전원 차단 / 프로세스 정지

    SW->>SW: lease 스윕 (sweepIntervalMs, 기본 1초)
    SW->>SW: leaseUntil 이 현재 시각을 지난 것을 감지
    Note over SW: attempt 1 이 retry.limit 5 미만<br/>→ delayed, 백오프 1초
    SW->>SW: retry 스윕 → delayed에서 ready로

    B->>MQ: consume_next
    MQ-->>B: 같은 messageKey, leaseId=L2, attempt=2
    B->>MQ: ack { leaseId = L2 }
    MQ-->>B: ok

    Note over A: 뒤늦게 되살아나 옛 토큰으로 확정 시도
    A->>MQ: ack { leaseId = L1 }
    MQ-->>A: ok=false — ERR_LEASE_MISMATCH<br/>lease not held, already expired,<br/>or held by another consumer
```

재배달까지 걸리는 시간은 `가시성 타임아웃 + lease 스윕 주기(≤1초) + 백오프 + retry 스윕 주기(≤1초)`입니다. 위 예시(가시성 2초, 백오프 초기값 1초)에서는 통상 3~5초입니다.

### 4. 재시도 소진과 DLQ, 그리고 재처리

```mermaid
sequenceDiagram
    autonumber
    participant W as Consumer
    participant MQ as MainMQ
    participant OP as 운영 도구

    loop attempt가 retry.limit에 도달하기 전
        W->>MQ: consume_next
        MQ-->>W: attempt = N
        W->>MQ: nack { reason, requeue: true }
        MQ-->>W: ok — state = ready
    end

    W->>MQ: consume_next
    MQ-->>W: attempt = retry.limit
    W->>MQ: nack { reason, requeue: true }
    Note over MQ: 재시도 한도 도달 → DLQ 이동
    MQ-->>W: ok — state = dlq

    OP->>MQ: list_dlq { queue }
    MQ-->>OP: messageKey, reason, attempt, dlqAt

    OP->>MQ: reprocess_dlq { messageKey }
    MQ-->>OP: ok — state = ready, attempt 리셋
```

`nack`의 `requeue`는 **기본값이 false**입니다. 생략하면 재시도 없이 곧바로 DLQ로 갑니다. 재시도를 원하면 명시해야 합니다.

재처리한 메시지는 TTL도 다시 시작합니다. 원래 만료 시각을 유지하려면 큐 정책의 `dlq.restartTtlOnReprocess`를 `false`로 두십시오. 이때 TTL이 이미 지난 메시지의 재처리는 `DLQ message has expired`로 거부되고 메시지는 DLQ에 남습니다.

`dlq.enabled`가 `false`인 큐에서는 재시도 한도에 도달한 메시지를 `<paths.dataRoot>/failed/<큐>/<messageId>.json`에 저장하고 큐에서 제거합니다. 본문(`payload`), 속성, 시도 횟수, 사유가 들어 있습니다. 다음과 같이 본문을 다시 발행할 수 있으며, 속성과 우선순위는 옮겨지지 않습니다. 데몬은 이 폴더를 정리하지 않습니다.

```bash
./yirangmq-cli-publisher --queue telemetry \
  --message "$(jq -r .payload data/failed/telemetry/3F2A-91C4-77B0-D18E-5A6C.json)"
```

SQLite와 Hybrid에서 저장된 내용이 손상된 메시지는 소비할 차례가 되면 사유 `damaged message: …`와 함께 DLQ로 옮기고 다음 메시지를 배달합니다. 내용을 복구하기 전에는 재처리할 수 없습니다. FileSystem은 그런 파일을 `inbox/`에 둔 채 건너뜁니다.

### 5. 메시지 상태 전이

```mermaid
stateDiagram-v2
    [*] --> ready : publish
    [*] --> delayed : publish — delayMs 지정 시

    ready --> inflight : consume_next — lease 획득
    inflight --> [*] : ack — 삭제 (FileSystem·Hybrid는 archive/로 이동)

    inflight --> ready : 한도 미만에서 nack (requeue true) — 즉시 재획득 가능
    inflight --> delayed : 한도 미만에서 lease 만료 — 백오프 적용
    delayed --> ready : retry 스윕

    inflight --> dlq : nack (requeue false) 또는 DLQ 사용 시 retry.limit 도달
    inflight --> [*] : retry.limit 도달 — dlq.enabled가 false이면 파일로 저장
    dlq --> ready : reprocess_dlq — attempt 리셋, TTL 재시작

    ready --> [*] : TTL 만료 — ttl 스윕이 purge
    delayed --> [*] : TTL 만료
```

재시도 한도에 도달하기 전에는 `nack requeue=true`로 메시지를 즉시 `ready` 상태로 되돌릴 수 있습니다. 백오프는 **lease 만료 경로에만** 적용됩니다. 재시도 간격을 두려면 lease 만료에 맡기거나 애플리케이션에서 대기하십시오.

---

## Quick Start

### Docker (권장)

```bash
git clone https://github.com/ngee044/yirang-message-queue.git
cd yirang-message-queue/docker

./docker-compose.sh up
./docker-compose.sh health
./docker-compose.sh publish telemetry '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.5}'
./docker-compose.sh consume telemetry
./docker-compose.sh down
```

### 로컬 빌드

요구사항: CMake 3.21+, C++23 컴파일러(GCC 13+ / Clang 19+, libc++를 쓰면 Clang 20+), vcpkg

```bash
./build.sh

# 터미널 1 — 데몬
cd build/out && ./MainMQ

# 터미널 2 — 발행
cd build/out && ./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.5}'

# 터미널 3 — 소비
cd build/out && ./yirangmq-cli-consumer consume --consumer-id worker-01
```

> **`build/out`에서 실행하십시오.** IPC 루트(`./ipc`)는 실행 시 작업 디렉터리 기준 상대 경로입니다. 다른 위치에서 실행하면 데몬과 다른 디렉터리를 보게 되어, 오류 없이 타임아웃만 발생합니다. 위치를 바꿔야 한다면 `--ipc-root`로 명시하십시오.

### 임베디드 타깃 크로스컴파일

```bash
./build.sh -m --static \
  --triplet arm64-linux \
  --toolchain /path/to/arm64-toolchain.cmake

# 또는 Docker buildx로 배포용 이미지 크로스 빌드 (QEMU, 느림)
cd docker && ./docker-compose.sh buildx linux/arm64
```

| 옵션 | 의미 |
|------|------|
| `--triplet` | vcpkg 타깃 triplet(`arm64-linux`, `arm-linux` 등). 의존성이 타깃 아키텍처로 빌드된다 |
| `--toolchain` | CMake 크로스 툴체인 파일. vcpkg가 chainload하며 타깃 컴파일러·시스루트를 지정 |
| `--static` | 런타임 정적 링크 — glibc/musl 버전 비의존, 구형 임베디드 배포에 유용 |
| `-m` / `--minsize` | MinSizeRel — 최소 크기 바이너리 |

---

## 사용법

### 데몬

```bash
cd build/out
./MainMQ
```

기동 로그(각 줄에 `[타임스탬프][레벨]` 접두사가 붙습니다):

```
[START]
[INFORMATION] Yi-Rang MQ starting...
[INFORMATION] Backend: SQLite
[INFORMATION] Node ID: local-01
[INFORMATION] Backend initialized successfully
[INFORMATION] Registered queue: telemetry
[INFORMATION] QueueManager started
[INFORMATION] Registered message schema 'TelemetryMessage' for queue 'telemetry'
[INFORMATION] FolderWatcher started on: ./ipc/requests
[INFORMATION] MailboxHandler started (root: ./ipc, mode: event-driven)
[INFORMATION] Operation mode: mailbox_sqlite
[INFORMATION] Yi-Rang MQ is running. Press Ctrl+C to stop.
```

확인할 지점 두 가지입니다.

- `Registered queue:` 와 `Registered message schema ... for queue` 가 찍히지 않으면 그 큐는 `queues[]`에 등록되지 않은 상태이며, 스키마 검증과 큐별 정책이 적용되지 않습니다.
- `mode: polling`으로 찍히면 파일 이벤트 대신 주기 스캔으로 동작합니다. Docker 볼륨에서는 efsw가 이벤트를 받지 못하므로 이 모드를 씁니다.

설정 파일은 **실행 파일과 같은 디렉터리**에서 `main_mq_configuration.json`을 읽습니다. 경로를 지정하는 옵션은 없고, 주요 값은 명령행으로 덮어쓸 수 있습니다.

```bash
./MainMQ --backend filesystem --db-path ./data/other.db --data-root ./data2 \
         --log-root ./logs2 --node-id edge-07 --visibility-timeout 60 \
         --write-console-log 3 --write-file-log 3
```

데몬이 받는 옵션은 위의 여덟 개이며, 이름과 값은 띄어 적습니다. 로그 레벨은 `0`(끔)부터 `7`까지입니다. 다음 가운데 하나라도 있으면 기동하지 않고, 이유를 콘솔에 남긴 뒤 종료 코드 1로 끝납니다. 이때는 저장소와 잠금 파일을 만들지 않고, 함께 적은 다른 옵션도 적용하지 않습니다.

- 모르는 옵션(`--help` 포함), `--backend=filesystem`처럼 `=`로 적은 옵션
- 값이 빠진 옵션, 어느 옵션에도 속하지 않는 낱말
- 정수가 아니거나 범위를 벗어난 숫자(`--visibility-timeout 60s`)
- `sqlite`, `filesystem`, `fs`가 아닌 `--backend`의 값(`hybrid`는 설정 파일에만 적을 수 있습니다)

`--visibility-timeout`이 0 이하이면 기동하고 기본값 30초를 씁니다.

이 검사가 없던 버전은 모르는 옵션과 `=`로 적은 옵션을 무시하고, 값이 빠진 옵션은 `true`로 읽고 기동했습니다. 그런 옵션을 원래 의도대로 고치면 저장소가 바뀌어 지금까지 쌓인 메시지가 보이지 않을 수 있습니다. 쓰던 저장소를 계속 쓰려면 다음과 같이 합니다.

- `--backend=filesystem`, `--db-path=./data/other.db`: 무시되던 옵션이므로 지웁니다.
- 값 없이 적은 `--db-path`: 작업 폴더의 `true`가 지금까지 쓴 DB이므로 `--db-path ./true`로 적습니다.

설정 파일에 적은 저장소의 종류나 내구성 값이 잘못되어도 기동하지 않습니다([설정](#설정)).

### 발행

기본 큐 `telemetry`에는 스키마가 등록되어 있습니다 — `deviceId`는 필수이며 문자열, `timestamp`는 있으면 숫자여야 합니다. 위반하면 `ERR_VALIDATION_FAILED`로 거부됩니다.

```bash
cd build/out

# 헬스 체크
./yirangmq-cli-publisher health

# 발행 (publish 명령 생략 가능)
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.5}'

# 큐 지정
./yirangmq-cli-publisher --queue telemetry --message '{"deviceId":"humidity-01","timestamp":1700000000,"humidity":65}'

# 특정 Consumer에게만 배달
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"alert":"high"}' --target worker-01

# 우선순위 (클수록 먼저 배달, 기본 0)
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"urgent":true}' --priority 10

# 지연 발행 (5초 후 ready)
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"scheduled":true}' --delay 5000

# 큐 상태 / 서버 메트릭
./yirangmq-cli-publisher status --queue telemetry
./yirangmq-cli-publisher metrics
```

### 소비와 확정

```bash
cd build/out

# 소비
./yirangmq-cli-consumer consume --queue telemetry --consumer-id worker-01
```

응답에서 `messageKey`와 `leaseId`를 받습니다.

```json
{
  "ok": true,
  "data": {
    "message": {
      "messageId": "3F2A-91C4-77B0-D18E-5A6C",
      "messageKey": "msg:telemetry:3F2A-91C4-77B0-D18E-5A6C",
      "queue": "telemetry",
      "payload": { "deviceId": "sensor-01", "timestamp": 1700000000, "temp": 25.5 },
      "priority": 0,
      "attempt": 1,
      "createdAt": 1754280000123
    },
    "lease": {
      "leaseId": "8C11-4D07-2B93-E5FA-6019",
      "messageKey": "msg:telemetry:3F2A-91C4-77B0-D18E-5A6C",
      "consumerId": "worker-01",
      "leaseUntil": 1754280030123
    }
  }
}
```

확정은 **lease를 보유한 consumer만** 할 수 있습니다. `--consumer-id`는 소비할 때와 같은 값이어야 하고, `--lease-id`를 함께 주면 만료·재리스된 stale 토큰까지 차단됩니다.

```bash
# 처리 성공
./yirangmq-cli-consumer ack \
  --message-key msg:telemetry:3F2A-91C4-77B0-D18E-5A6C \
  --lease-id 8C11-4D07-2B93-E5FA-6019 --consumer-id worker-01

# 처리 실패 — 재시도 (--requeue 없으면 곧바로 DLQ)
./yirangmq-cli-consumer nack \
  --message-key msg:telemetry:3F2A-91C4-77B0-D18E-5A6C \
  --lease-id 8C11-4D07-2B93-E5FA-6019 --consumer-id worker-01 \
  --reason "DB write timeout" --requeue

# 처리가 길어질 때 — 가시성 시간 갱신 (만료된 lease는 연장 불가)
./yirangmq-cli-consumer extend-lease \
  --message-key msg:telemetry:3F2A-91C4-77B0-D18E-5A6C \
  --lease-id 8C11-4D07-2B93-E5FA-6019 --consumer-id worker-01 --visibility 60
```

### DLQ 운영

```bash
./yirangmq-cli-consumer list-dlq --queue telemetry --limit 20
./yirangmq-cli-consumer reprocess --message-key msg:telemetry:3F2A-91C4-77B0-D18E-5A6C
```

`list-dlq` 응답에는 `messageKey`, `reason`, `attempt`, `dlqAt`이 담기고 **원본 payload는 포함되지 않습니다.** 내용을 확인해야 한다면 `reprocess`로 되돌린 뒤 소비하십시오.

### 전체 흐름 한 번 돌려보기

```bash
cd build/out

# 터미널 1
./MainMQ

# 터미널 2 — 3건 발행
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.1}'
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000001,"temp":25.2}'
./yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000002,"temp":25.3}'
./yirangmq-cli-publisher status --queue telemetry     # ready = 3

# 터미널 3 — 1건 정상 처리
./yirangmq-cli-consumer consume --consumer-id worker-01
./yirangmq-cli-consumer ack --message-key <key1> --lease-id <lease1> --consumer-id worker-01

# 1건 재시도 요청
./yirangmq-cli-consumer consume --consumer-id worker-01
./yirangmq-cli-consumer nack --message-key <key2> --lease-id <lease2> --consumer-id worker-01 \
  --reason "sensor fault" --requeue

# 1건은 확정하지 않고 방치 → 가시성 타임아웃(기본 30초) 후 자동 회수
./yirangmq-cli-consumer consume --consumer-id worker-01

# 30초 뒤 상태 확인 — 방치한 메시지가 delayed 를 거쳐 ready 로 돌아온다
./yirangmq-cli-publisher status --queue telemetry
./yirangmq-cli-consumer list-dlq --queue telemetry
```

### 동작 시연 한 번에 돌려보기

`Samples/yirangmq-demo/`에 애플리케이션 계층 프로세스 세 개(센서 발행, 상주 워커, 운영 콘솔)로 구성된 시연 예제가 있습니다. 한 명령으로 여섯 장면이 순서대로 돌아가고 각 장면이 통과/실패로 판정됩니다.

```bash
./build.sh
cd build/out && ./run-demo.sh          # 데몬이 없으면 스스로 띄웁니다
cd build/out && ./run-demo.sh --act 3  # 특정 장면만
```

| 장면 | 확인하는 것 |
|------|------------|
| 1 | 발행 → 소비 → ack 정상 흐름 |
| 2 | 스키마 위반 프레임이 발행 시점에 거부된다 |
| 3 | 처리 중 멈춘 워커의 메시지가 다른 워커에게 재배달되고, 늦은 ack은 거부된다 |
| 4 | 재시도가 소진되면 DLQ로 격리된다 |
| 5 | `reprocess`로 되돌리면 `attempt`가 초기화되고 정상 처리된다 |
| 6 | 지정 배달한 메시지는 대상 워커만 받는다 |

장면 3의 실제 출력입니다. `demo-monitor` 줄이 상태 전이 타임라인입니다.

```text
t+   0.4s  demo-monitor       ready=0 inflight=1 delayed=0 dlq=0
t+   2.6s  demo-monitor       ready=0 inflight=0 delayed=1 dlq=0
t+   4.1s  demo-worker-standby 수신 attempt=2 msg:telemetry:41F2-C136-8AF9-D3C8-9A0F
t+   4.1s  demo-worker-standby 처리 완료 -> ack msg:telemetry:41F2-C136-8AF9-D3C8-9A0F
t+   6.1s  demo-worker-01     늦은 ack 거부됨 — ERR_LEASE_MISMATCH: ack rejected: lease not held,
                              already expired, or held by another consumer
```

Docker에서는 `cd docker && ./docker-compose.sh demo`로 실행합니다.

### 파일로 직접 진단하기

브로커에 붙지 않고도 상태를 볼 수 있다는 것이 이 큐의 실질적 장점입니다.

```bash
cd build/out

# 통신 채널의 현재 상태
ls -R ipc/
# ipc/requests/     대기 중인 요청
# ipc/processing/   처리 중인 요청
# ipc/responses/<clientId>/   아직 수거되지 않은 응답
# ipc/dead/         거부·기한초과로 격리된 요청 (.reason 사이드카 동반)

# 메시지 원장 (SQLite 백엔드)
sqlite3 data/yirangmq.db \
  "select message_key, state, attempt, lease_consumer_id, target_consumer_id from msg_index;"

# FileSystem 백엔드라면 디렉터리가 곧 상태다
ls data/fs/telemetry/     # inbox/ processing/ delayed/ archive/ dlq/
```

### 감시 에이전트 (선택)

`yirangmq-agent`는 데몬을 Mailbox IPC로 주기적으로 조회해 이상 징후를 파일로 남기는 별도 프로세스입니다. 기본 빌드에 포함되며, 데몬과 CLI는 이 프로그램 없이 동작합니다.

| 기능 | 현재 상태 |
|------|-----------|
| 규칙 기반 감시 `watch --no-llm` | 동작합니다. LLM 없이 아래 규칙으로 탐지합니다 |
| LLM 진단 `ask`, LLM 모드 `watch` | 실제 API 전송이 아직 없습니다. 실행할 수 있는 provider는 시험용 `scripted`뿐이며, 출고 설정(`provider.type: "anthropic"`) 그대로는 안내 문구와 함께 종료 코드 1로 끝납니다 |

```bash
cd build/out

# 데몬과 같은 작업 디렉터리에서 실행한다 (설정의 상대 경로는 작업 디렉터리 기준)
./yirangmq-agent watch --no-llm
./yirangmq-agent watch --no-llm --max-cycles 2 --ipc-root ./ipc --report-dir ./agent/reports
./yirangmq-agent help
```

설정은 실행 파일 옆의 `agent_configuration.json`에서 읽습니다. 감시할 큐는 `queues[]`에 적거나, `daemonConfigPath`에 데몬 설정 파일 경로를 주어 등록된 큐를 가져옵니다. 조회 주기는 `watch.pollIntervalMs`(기본 5000)입니다.

POSIX 환경에서 `ask`가 변경 작업의 승인을 요청할 때는 입력과 같은 터미널에 안내를 표시합니다. 표준 오류와 표준 출력 중 어느 쪽으로도 안내를 표시할 수 없으면 입력을 받지 않고 취소합니다.

| 이벤트 | 조건 (기본값) |
|--------|---------------|
| `daemon.unreachable` | `health`가 2주기 연속 실패 |
| `queue.unreachable` | `health`는 성공하는데 그 큐의 조회(`status`)가 2주기 연속 실패. 저장소 전체가 고장이면 감시하는 큐마다 한 건씩 나옵니다 |
| `dlq.increased` | 큐의 DLQ 건수가 직전 주기보다 늘어남. 쿨다운으로 미룬 증가가 있으면 그 증가 전의 건수와 비교합니다. 새로 들어온 키를 함께 기록합니다(큐당 한 주기에 50건까지 조회) |
| `backlog.threshold` | `ready`가 큐별 `backlogThreshold` 이상 |
| `backlog.stalled` | `ready`가 남아 있는데 줄지 않은 채 6주기 지속 |
| `retry.storm` | 한 주기의 `nack`이 20건 이상이거나, 큐의 `delayed`가 3주기 연속 증가 |
| `error.rate` | 한 주기의 요청이 20건 이상이고 그 20% 이상이 실패 |
| `inflight.suspect` | DLQ를 끈 큐에서 `inflight`가 줄지 않은 채 12주기 지속 |

결과는 `output.reportDir`(기본 `./agent/reports`)의 `events-<세션>.jsonl`(탐지 이벤트)과 `report-<세션>.jsonl`(첫 관측과 묶음 진단)에 남습니다. 콘솔, syslog, 웹훅으로는 알리지 않으므로 이 파일을 읽어 전달하는 수단은 직접 붙여야 합니다.

알아 둘 한계:

- 같은 종류·같은 큐의 이벤트는 쿨다운(`watch.cooldownSec`, 기본 600초) 동안 다시 내지 않습니다. 그 사이에 DLQ가 더 늘면, 쿨다운이 끝난 뒤에도 늘어난 채로 있을 때 누적 증가분을 `dlq.increased` 한 건으로 알립니다. 쿨다운이 끝나기 전에 늘기 전 건수 이하로 줄거나 에이전트가 끝나면 그 증가분은 기록되지 않습니다. `dlq.increased`는 DLQ를 확인하라는 신호로 받고, 실제 건수는 `list-dlq`로 확인하십시오.
- FileSystem 저장소에서 큐의 폴더가 없어지면 데몬은 빈 큐로 답하므로 `queue.unreachable`로 알 수 없습니다. 폴더를 읽지 못하는 경우(권한, 디스크 오류)는 알립니다.
- 상태를 메모리에만 두므로 다시 시작하면 그 시점을 기준으로 삼습니다. 에이전트가 꺼져 있던 동안의 변화는 이벤트가 되지 않습니다.
- Docker runtime 이미지에는 포함되지 않습니다.

---

## CLI 레퍼런스

### yirangmq-cli-publisher

| 명령 | 설명 |
|------|------|
| (기본) | 메시지 발행 |
| `status` | 큐 상태 조회 — ready / inflight / delayed / dlq 카운트와 등록된 정책 |
| `health` | 데몬 생존 확인 (백엔드를 건드리지 않음) |
| `metrics` | 데몬 전역 요청·오류·처리시간 카운터 |
| `help` | 도움말 |

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `--message <json>` | 메시지 페이로드 (발행 시 필수) | - |
| `--queue <name>` | 큐 이름 | 설정 파일 값 (`telemetry`) |
| `--target <id>` | 지정 배달 대상 Consumer ID | 미지정 = 아무 Consumer |
| `--priority <n>` | 우선순위 (클수록 먼저). 32비트 정수 | 0 |
| `--delay <ms>` | 지연 발행. 단위 없이 밀리초로 적습니다 (5초는 `5000`) | 0 |
| `--client-id <id>` | 클라이언트 ID (응답 디렉터리 이름) | 설정 파일 값 |
| `--ipc-root <path>` | IPC 루트 경로 | `./ipc` |
| `--timeout <ms>` | 응답 대기 시간 | 30000 |

### yirangmq-cli-consumer

| 명령 | 설명 |
|------|------|
| (인자 없음) | 메시지 소비 — 설정 파일의 큐를 사용합니다. 옵션을 줄 때는 `consume`을 명시해야 합니다 |
| `consume` | 메시지 소비 — lease 획득 |
| `ack` | 처리 완료 확정 (SQLite는 삭제, FileSystem·Hybrid는 `archive/`로 이동) |
| `nack` | 처리 실패 통보 (재시도 또는 DLQ) |
| `extend-lease` | 가시성 시간 갱신 |
| `list-dlq` | DLQ 목록 조회 |
| `reprocess` | DLQ 메시지를 ready로 되돌림 |
| `help` | 도움말 |

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `--queue <name>` | 큐 이름 | 설정 파일 값 (`telemetry`) |
| `--consumer-id <id>` | Consumer ID — lease 소유자 | 설정 파일 값 (`worker-01`) |
| `--message-key <key>` | 메시지 키 (ack / nack / extend-lease / reprocess 필수) | - |
| `--lease-id <id>` | Lease 토큰 — stale 토큰 차단용 | 생략 시 검사 안 함 |
| `--reason <text>` | NACK 사유 (DLQ에 기록됨) | 빈 문자열 |
| `--requeue [true\|false]` | NACK 시 재시도 여부 | **false** |
| `--visibility <sec>` | 가시성 타임아웃. 1 이상, 단위 없이 초로 적습니다 | 30 |
| `--limit <n>` | `list-dlq` 조회 개수(32비트 정수). 최근에 이동한 것부터. 음수이면 전부 | 100 |
| `--ipc-root <path>` | IPC 루트 경로 | `./ipc` |
| `--timeout <ms>` | 응답 대기 시간 | 30000 |

> `--consumer-id`를 생략하면 설정 파일 값이 쓰입니다. `ack` / `nack` / `extend-lease`는 소비할 때와 **동일한 값**이어야 하며, 불일치하면 확정이 거부됩니다.

### 잘못된 인자

두 CLI는 요청을 보내기 전에 인자를 확인합니다. 다음 가운데 하나라도 있으면 요청을 보내지 않고, 이유를 알린 뒤 종료 코드 1로 끝납니다. `--help`를 함께 적으면 도움말만 출력합니다.

| 경우 | 예 |
|------|----|
| 모르는 옵션이나 명령 | `--prority 5`, `stauts` |
| `--옵션=값` 형식 | `--queue=telemetry` (`--queue telemetry`로 적습니다) |
| 값이 빠진 옵션. `--`로 시작하는 값도 빠진 것으로 봅니다 | `--queue --message '{}'` |
| 정수가 아니거나 범위를 벗어난 숫자 | `--delay 5s`, `--timeout 0`, `--priority 2147483648` |
| 어디에도 속하지 않는 낱말 | 따옴표를 빠뜨려 나뉜 `--message {"a": 1}` |
| `--requeue`에 `true`, `false`, `1`, `0`, `yes`, `no`가 아닌 값 | `--requeue False` |

---

## 설정

### main_mq_configuration.json

```json
{
  "schemaVersion": "0.1",
  "nodeId": "local-01",
  "backend": "sqlite",

  "paths": { "dataRoot": "./data", "logRoot": "./logs" },

  "ipc": {
    "root": "./ipc",
    "requestsDir": "requests",
    "processingDir": "processing",
    "responsesDir": "responses",
    "deadDir": "dead",
    "staleTimeoutMs": 30000,
    "deadRetentionMs": 86400000,
    "pollIntervalMs": 100,
    "useFolderWatcher": true
  },

  "sqlite": {
    "dbPath": "./data/yirangmq.db",
    "kvTable": "kv",
    "messageIndexTable": "msg_index",
    "schemaPath": "./sqlite_schema.sql",
    "busyTimeoutMs": 5000,
    "journalMode": "WAL",
    "synchronous": "FULL"
  },

  "filesystem": {
    "root": "./data/fs",
    "inboxDir": "inbox",
    "processingDir": "processing",
    "archiveDir": "archive",
    "dlqDir": "dlq",
    "metaDir": "meta",
    "maxMessagesPerQueue": 10000
  },

  "lease": { "visibilityTimeoutSec": 30, "sweepIntervalMs": 1000 },

  "policyDefaults": {
    "visibilityTimeoutSec": 30,
    "ttlSec": 0,
    "retry": { "limit": 5, "backoff": "exponential", "initialDelaySec": 1, "maxDelaySec": 60 },
    "dlq": { "enabled": true, "queue": "telemetry-dlq", "retentionDays": 14, "restartTtlOnReprocess": true }
  },

  "queues": [
    {
      "name": "telemetry",
      "policy": {
        "visibilityTimeoutSec": 30,
        "ttlSec": 0,
        "retry": { "limit": 5, "backoff": "exponential", "initialDelaySec": 1, "maxDelaySec": 60 },
        "dlq": { "enabled": true, "queue": "telemetry-dlq", "retentionDays": 14, "restartTtlOnReprocess": true }
      },
      "messageSchema": {
        "name": "TelemetryMessage",
        "rules": [
          { "field": "deviceId",  "type": "required" },
          { "field": "deviceId",  "type": "type", "expectedType": "string" },
          { "field": "timestamp", "type": "type", "expectedType": "number" }
        ]
      }
    }
  ]
}
```

주요 항목만 정리하면 다음과 같습니다.

| 항목 | 의미 |
|------|------|
| `backend` | `sqlite` / `filesystem`(또는 `fs`) / `hybrid`. 소문자로 적습니다. 다른 값이면 `--backend`로 덮어써도 기동하지 않습니다 |
| `ipc.useFolderWatcher` | `true`면 파일 이벤트 기반, `false`면 주기 스캔. Docker 볼륨에서는 이벤트가 전달되지 않으므로 `false` |
| `ipc.staleTimeoutMs` | `processing/`에 이 시간 이상 머문 요청을 `dead/`로 격리 |
| `ipc.deadRetentionMs` | `dead/` 항목 보존 기간 (기본 24시간). `0`이면 보존하지 않고 음수이면 기본값을 씁니다 |
| `sqlite.journalMode` | `DELETE` / `TRUNCATE` / `PERSIST` / `MEMORY` / `WAL` / `OFF`. SQLite와 Hybrid에 적용되며, 다른 값이면 기동하지 않습니다 |
| `sqlite.synchronous` | `OFF` / `NORMAL` / `FULL` / `EXTRA`. 다른 값이면 기동하지 않습니다. 기본값 `FULL`은 커밋마다 디스크에 동기화합니다. `NORMAL`은 요청이 빨라지지만 전원이 끊기면 이미 성공으로 답한 마지막 커밋이 사라질 수 있습니다. SQLite와 Hybrid에 적용됩니다 |
| `filesystem.maxMessagesPerQueue` | FileSystem 저장소에서 큐 하나에 쌓을 수 있는 최대 건수. 기본값 10000, `0`이면 제한하지 않고 음수이면 기본값을 씁니다. 정하는 방법은 [아래](#filesystem의-최대-건수)에 있습니다 |
| `lease.visibilityTimeoutSec` | 등록되지 않은 큐에서 `visibilityTimeoutSec` 없이 온 소비·연장 요청의 lease 기한. 등록된 큐는 정책의 `visibilityTimeoutSec`을 씁니다 |
| `lease.sweepIntervalMs` | 만료 lease 회수 주기 |
| `policyDefaults` | `queues[]` 항목이 생략한 정책 필드에 채워지는 기본값. 등록되지 않은 큐에는 적용되지 않습니다 |
| `queues[]` | 큐별 정책과 메시지 스키마. **런타임 등록 명령은 없으며, 추가 후 데몬을 재기동해야 합니다** |
| `retry.backoff` | `exponential` / `linear` / `fixed` (그 외 값은 경고 후 `exponential`로 대체) |
| `dlq.enabled` | `false`면 재시도 한도에 도달한 메시지를 DLQ 대신 `<paths.dataRoot>/failed/`에 파일로 저장합니다. `requeue` 없는 `nack`은 이 설정과 관계없이 DLQ로 갑니다 |
| `dlq.restartTtlOnReprocess` | 재처리할 때 TTL을 다시 시작할지 정합니다. 기본값 `true` |
| `dlq.retentionDays` | DLQ 보존 기간. `dlq.enabled`가 `false`인 큐에는 적용되지 않습니다 |

큐를 등록하지 않아도 발행은 성공하지만, 스키마 검증과 큐별 정책이 적용되지 않습니다. 운영 큐는 반드시 `queues[]`에 등록하십시오.

`backend`, `sqlite.journalMode`, `sqlite.synchronous`의 값을 인식하지 못하면 데몬은 이유를 오류 로그에 남기고 종료 코드 1로 끝납니다. 다른 저장소나 약한 내구성으로 운영하는 일을 막기 위한 것이며, 이때 저장소와 잠금 파일은 만들지 않습니다. 콘솔 로그와 파일 로그의 레벨이 모두 `2`보다 낮으면 이유가 남지 않습니다. 파일 로그의 기본값은 `0`이므로, 원인을 확인할 때는 `--write-console-log`를 빼고 기동합니다. `journalMode`와 `synchronous`는 대소문자를 구분하지 않습니다. 빈 문자열이면 지정하지 않고 SQLite에 맡깁니다. FileSystem 저장소에서는 두 값을 확인하지 않습니다. 설정 파일이 없거나 JSON이 깨진 경우는 다릅니다. 이때는 기본값으로 기동합니다([운영·관측](#운영관측) 참고).

### 백엔드 선택 기준

| 백엔드 | 특징 | 적합한 환경 |
|--------|------|------------|
| **SQLite** | 트랜잭션, WAL, 빠른 상태 조회 | 기본 선택. 안정적인 lease/retry가 필요한 경우 |
| **FileSystem** | 디렉터리가 곧 상태, SQLite 불필요. 소비 한 번이 대기 중인 파일을, 5초마다 도는 만료 정리가 대기와 DLQ의 파일을 모두 읽으므로, 적체나 DLQ가 쌓이면 다른 큐의 요청까지 느려집니다. 큐마다 쌓을 수 있는 건수를 [설정](#filesystem의-최대-건수)으로 제한합니다 | 현장 디버깅 중심이고 적체와 DLQ가 수백 건 이하로 유지되는 경우 |
| **Hybrid** | SQLite 인덱스 + 파일 payload | 큰 페이로드와 빠른 조회를 함께 원하는 경우 |

`hybrid`는 설정 파일로만 선택할 수 있습니다(`--backend` 옵션은 `sqlite`와 `filesystem`(또는 `fs`)만 받으며, 다른 값이면 기동하지 않습니다).

Hybrid는 본문 파일을 항상 데몬의 작업 폴더 아래 `./data/payloads`에 둡니다. 본문을 둘 볼륨이 붙은 뒤에, 늘 같은 폴더에서 기동하십시오. 그러지 않으면 그동안 발행한 메시지의 본문이 다른 곳에 저장되어 배달되지 않습니다(DB가 같은 파일이면 손상된 메시지로 보고 DLQ로 옮깁니다). SQLite 저장소를 그대로 둔 채 `hybrid`로 바꾸면 메시지가 남은 큐의 발행과 소비가 오류로 끝나거나, 전에 Hybrid를 쓴 폴더이면 남은 메시지가 DLQ로 옮겨집니다. 큐를 비운 뒤에 바꾸십시오.

FileSystem과 Hybrid는 확정(`ack`)한 메시지를 지우지 않고 큐별 `archive/` 폴더로 옮기며, 데몬은 이 폴더를 정리하지 않습니다. 저장 공간이 작은 장비에서는 오래된 파일을 주기적으로 직접 지워야 합니다. SQLite는 확정할 때 행을 삭제합니다.

FileSystem 큐 이름이 `filesystem.metaDir`(기본 `meta`)과 같아도 기존 큐와 파일을 그대로 사용합니다. 데몬은 공유 폴더에서 메시지와 정책·임대·지연 기록을 구분합니다. 이전 버전에서 지연 배달이나 만료 정리가 멈춰 있었다면 데몬을 갱신한 뒤 `status`로 상태를 확인하십시오. 감시 에이전트의 `INC-26` 경고는 구버전 데몬과 함께 쓸 때의 주의 사항입니다.

### FileSystem의 최대 건수

FileSystem 저장소는 큐마다 `filesystem.maxMessagesPerQueue`건까지 저장합니다. 등록하지 않은 큐에도 같은 한도를 적용합니다. `status`가 보여 주는 ready, inflight, delayed, dlq를 모두 더해 세며, `archive/`로 옮긴 메시지는 세지 않습니다. macOS처럼 대소문자를 구분하지 않는 파일 시스템에서는 대소문자만 다른 큐 이름(`abc`와 `ABC`)을 함께 쓰지 마십시오. 폴더가 같아서 메시지가 섞이고 한도도 맞지 않습니다.

- 한도에 이르면 `publish`와 `batch_publish`를 `ERR_QUEUE_FULL`로 거부합니다. 저장된 메시지는 지우지 않으며, 소비, 확정, 재시도, DLQ 이동, 재처리는 계속 동작합니다.
- `batch_publish`는 묶음 전체가 들어갈 자리가 없으면 한 건도 저장하지 않습니다. 한도보다 큰 묶음은 빈 큐에서도 거부하므로 나눠 보내십시오.
- 거부한 발행은 `metrics`에서 `internal` 오류로 셉니다. 감시 에이전트를 쓰면 `error.rate` 알림이 올 수 있습니다.
- 확정한 메시지와 만료되거나 보존 기간이 지나 삭제된 메시지만큼 자리가 생깁니다. DLQ를 비우는 명령은 없습니다. DLQ가 자리를 차지하면 재처리해 소비하거나 `dlq.retentionDays`가 지나기를 기다려야 합니다. 등록하지 않은 큐의 DLQ에는 보존 기간이 없으므로 저절로 비지 않습니다.
- SQLite와 Hybrid에는 적용되지 않습니다.

설정에 이 항목이 없어도 기본값 10,000건을 적용합니다. 이 항목이 없던 버전에서 올릴 때는 먼저 `status`로 큐마다 네 값의 합을 확인하십시오. 이미 한도에 이른 큐는 메시지를 그대로 둔 채 발행만 거부하므로, 한도를 올리거나 먼저 비워야 합니다.

**한도를 높게 잡으면 다른 큐의 요청이 기다립니다.** 데몬은 요청을 하나씩 처리하고, FileSystem은 소비할 때와 만료를 정리할 때 남아 있는 파일을 읽기 때문입니다. 알려진 한계이며, 다음을 기준으로 환경에 맞게 정하십시오.

| 모든 큐에 남은 건수의 합 | 예 | 다른 큐의 요청이 기다린 최대 시간 |
|---|---|---|
| 1,000건 | 큐 1개에 1,000건 | 0.03~0.1초 |
| 10,000건 | 큐 1개에 10,000건, 또는 큐 10개에 1,000건씩 | 약 0.2초 |
| 30,000건 | 큐 3개에 10,000건씩 | 0.6~0.7초 |
| 100,000건 | 큐 10개에 10,000건씩 | 2~4초 |

macOS arm64, SSD에서 본문 200바이트인 메시지로 여러 번 잰 값이며, 만료를 정리하는 5초마다 이만큼 기다릴 수 있습니다. 건수가 많을수록 그때의 장비 상태에 따라 차이가 커집니다. 본문이 4KB이면 10,000건에서 약 0.4초였습니다. 저장 장치가 느린 장비에서는 더 길어지므로 대상 장비에서 확인하십시오.

- 기다리는 시간은 큐 하나가 아니라 **모든 큐에 남은 건수의 합**을 따릅니다. 큐가 여러 개이면 한도에 큐의 수를 곱한 값으로 계산하십시오.
- 소비자가 멈춘 동안 쌓일 건수(초당 발행 건수 × 견뎌야 하는 초)보다 크게 잡아야 발행이 거부되지 않습니다. 이 값이 위 표에서 감당할 수 있는 건수를 넘으면 SQLite를 쓰십시오.
- 적체를 비울 때는 `batch_consume`을 쓰십시오. 단건 소비는 한 번마다 그 큐에서 대기 중인 파일을 모두 읽고(10,000건이면 약 0.2초), 그동안 다른 요청도 기다립니다. 묶음 소비는 묶음마다 한 번만 읽습니다.

### Publisher / Consumer 설정

```json
// publisher_configuration.json
{
  "ipc": { "root": "./ipc", "requestsDir": "requests", "responsesDir": "responses", "timeoutMs": 30000 },
  "publisher": { "queue": "telemetry", "target": "", "priority": 0 },
  "logging": { "writeConsole": 3, "writeFile": 0, "logRoot": "./logs" },
  "clientId": "publisher-01"
}

// consumer_configuration.json
{
  "ipc": { "root": "./ipc", "requestsDir": "requests", "responsesDir": "responses", "timeoutMs": 30000 },
  "consumer": { "queue": "telemetry", "consumerId": "worker-01", "visibilityTimeoutSec": 30 },
  "logging": { "writeConsole": 3, "writeFile": 0, "logRoot": "./logs" }
}
```

`priority`는 32비트 정수, `visibilityTimeoutSec`은 1~2,147,483,647이어야 합니다. 벗어나면 데몬이 요청을 거부하고 CLI는 종료 코드 1로 끝납니다.

---

## 애플리케이션에 붙이기

CLI를 감쌀 필요 없습니다. 애플리케이션은 `CommonLibrary/MailboxClient`를 링크해 직접 통신합니다.

```cmake
target_link_libraries(my_app PUBLIC Utilities MailboxClient nlohmann_json::nlohmann_json)
target_include_directories(my_app PRIVATE "${CMAKE_SOURCE_DIR}/CommonLibrary/MailboxClient")
```

노출된 함수는 하나입니다. 요청 봉투 생성, 원자적 쓰기, 응답 폴링, 응답 파일 정리까지 모두 이 안에서 처리됩니다.

```cpp
#include "MailboxClient.h"

MailboxIPC::ClientConfig config;   // root="./ipc", timeout_ms=30000 (기본값이 데몬과 일치)

// 발행
nlohmann::json frame{ { "deviceId", "sensor-01" }, { "timestamp", 1700000000 }, { "temp", 25.5 } };

nlohmann::json payload;
payload["queue"]   = "telemetry";
payload["message"] = frame.dump();          // 주의: JSON 텍스트(문자열)로 넣는다

auto response = MailboxIPC::send_request(config, "sensor-gateway", "publish", payload, 5000);

if (!response)                               // 전송·응답 수신 실패. response.error()는 문자열
{
    return;
}
if (!response->value("ok", false))           // 명령 실패. (*response)["error"]는 {code, message} 객체
{
    return;
}
auto message_key = (*response)["data"]["messageKey"].get<std::string>();
```

소비 루프는 다음 형태가 됩니다. 롱폴링이 없으므로 대기는 애플리케이션이 담당합니다.

```cpp
#include <chrono>
#include <thread>

nlohmann::json ask;
ask["queue"]                = "telemetry";
ask["consumerId"]           = "worker-01";
ask["visibilityTimeoutSec"] = 30;

while (running)
{
    auto response = MailboxIPC::send_request(config, "worker-01", "consume_next", ask, 5000);
    if (!response || !response->value("ok", false))
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        continue;
    }

    const auto& data = (*response)["data"];
    if (data["message"].is_null())            // 빈 큐는 오류가 아니다
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        continue;
    }

    const auto& message = data["message"];
    const auto& lease   = data["lease"];

    // ... 업무 처리 ...

    nlohmann::json settle;
    settle["messageKey"] = message["messageKey"];
    settle["leaseId"]    = lease["leaseId"];
    settle["consumerId"] = lease["consumerId"];
    MailboxIPC::send_request(config, "worker-01", "ack", settle, 5000);
}
```

### 통합 시 반드시 지켜야 하는 것

| 항목 | 내용 |
|------|------|
| `message`는 문자열 | `publish` payload의 `message`는 JSON 객체가 아니라 **`dump()`한 문자열**입니다. 객체를 넣으면 `ERR_PARSE_ERROR` |
| 빈 큐 판별 | `ok == true && data["message"].is_null()`. `ok == false`가 아닙니다 |
| 시도 횟수 필드 | `attempt` — **단수**입니다 |
| `requeue` 기본값 | `nack`의 `requeue`는 기본 `false`. 생략하면 즉시 DLQ |
| 소유권 | `consumerId`는 정확히 일치해야 합니다. `leaseId`는 비우면 검사를 생략하고, 넣으면 정확히 일치해야 합니다 |
| JSON 중첩 | 요청 파일, `message`, `attributes`는 각각 100단계까지 중첩할 수 있습니다. 넘는 요청 파일은 응답 없이 `dead/`로 격리되고, 넘는 `message`나 `attributes`는 `ERR_INVALID_REQUEST`로 거부됩니다 |
| clientId 문자셋 | `A-Z a-z 0-9 . _ -` 1~128자만 허용됩니다. 위반하면 응답 파일이 생성되지 않고 요청이 `dead/`로 격리됩니다 |
| 숫자의 범위 | `priority`는 32비트 정수, `visibilityTimeoutSec`은 1~2,147,483,647, `delayMs`는 현재 시각에 더했을 때 64비트 정수에 들어가는 값이어야 합니다. 벗어나면 `ERR_INVALID_REQUEST`로, 숫자가 아니면 `ERR_PARSE_ERROR`로 거부합니다. `delayMs`가 음수이면 기다리지 않고 배달하며, 같은 우선순위에서는 먼저 발행한 메시지보다 앞설 수 있습니다. `batch_consume`의 `maxMessages`는 1~100으로 맞추고, `list_dlq`의 `limit`은 음수이면 전부, 0이면 빈 목록을 답합니다. 이 둘도 64비트 정수를 벗어나면 거부합니다 |
| 가시성 타임아웃 | 소비(`consume_next`, `batch_consume`)와 `extend_lease`는 payload의 `visibilityTimeoutSec`을 사용합니다. 생략하면 큐 정책의 `visibilityTimeoutSec`, 등록되지 않은 큐이면 `lease.visibilityTimeoutSec`이 적용됩니다 |
| 작업 디렉터리 | IPC 루트는 작업 디렉터리 기준 상대 경로입니다. 데몬과 같은 곳을 가리키게 하십시오 |
| 재시도 안전성 | `publish`와 `ack`은 멱등하지 않습니다. 타임아웃 후 무조건 재시도하면 중복이 생길 수 있습니다 |
| 타임아웃의 의미 | 응답 타임아웃은 실패가 아니라 **결과 불명**입니다. 요청이 실행된 뒤 응답만 받지 못했을 수 있습니다. 중복 제거 키가 없으므로 본문에 업무 키를 넣고 소비자가 중복을 걸러야 합니다 |
| lease 거부의 오류 코드 | 다른 소비자, 만료, 중복 확정으로 거부된 `ack` / `nack` / `extend_lease`는 `ERR_LEASE_MISMATCH`로 옵니다. 재시도하지 말고 그 메시지가 다시 배달될 수 있다고 처리하십시오. 저장소 오류는 `ERR_INTERNAL_ERROR`이며, lease가 유효한 동안에는 같은 토큰으로 다시 요청할 수 있습니다 |
| 큐가 가득 참 | FileSystem 저장소에서 큐의 건수가 `filesystem.maxMessagesPerQueue`에 이르면 발행이 `ERR_QUEUE_FULL`로 거부됩니다. 메시지는 저장되지 않았으므로 자리가 생긴 뒤 다시 발행해도 중복되지 않습니다. 바로 되풀이하지 말고 간격을 두십시오 |
| 등록되지 않은 큐 | 설정에 없는 큐 이름으로도 발행과 소비가 성공합니다. 이때 스키마 검증, TTL, `policyDefaults`가 적용되지 않습니다. 재시도 한도는 5회로 고정되고, 도달하면 DLQ로 이동합니다. 그 DLQ에는 보존 기간이 없습니다. `status` 응답에 `policy` 키가 없으면 등록되지 않은 큐입니다 |

명령 문자열은 `publish`, `consume_next`, `ack`, `nack`, `extend_lease`, `status`, `health`, `metrics`, `list_dlq`, `reprocess_dlq`입니다. 여러 건을 한 요청으로 처리하는 `batch_publish`, `batch_consume`도 있습니다. `publish`의 `message`는 JSON을 담은 문자열이지만, `batch_publish`의 `messages[].message`는 JSON 값 그대로입니다. `batch_publish`는 스키마 검증을 통과한 메시지만 저장하고 건너뛴 건수를 `skipped`로 알리며, 모두 탈락하면 `ERR_VALIDATION_FAILED`로 답합니다. 범위를 벗어난 숫자가 하나라도 있거나 큐에 묶음 전체의 자리가 없으면 한 건도 저장하지 않습니다. 대소문자는 구분하지 않으므로 `consumeNext`, `extendLease`, `listDlq` 형태도 동작하지만, 하이픈 형태(`extend-lease`, `list-dlq`)는 CLI 서브커맨드 이름일 뿐이며 프로토콜 값이 아닙니다.

---

## 실무 적용 관점

### 유실·중복에 대한 계약

| 보장 | 구현 |
|------|------|
| 배달 의미론 | **at-least-once.** 확정 전 소비자 장애 시 재배달됩니다 |
| 중복 확정 차단 | Lease 토큰 + consumer ID 검증. 만료·재리스된 토큰의 `ack`/`nack`/`extend_lease`는 거부됩니다 |
| 쓰기 내구성 | 요청·응답·페이로드 모두 `임시파일 → fsync → rename → 부모 디렉터리 fsync`. 디스크가 가득 차면 rename 전에 중단하므로 부분 기록 파일이 승격되지 않습니다 |
| 크래시 복구 | SQLite WAL + busy timeout. 재기동 후 만료 lease는 스윕이 회수하므로 `inflight`에 영구 고착되지 않습니다. 메시지를 옮기던 중에 데몬이 끝났으면 다음 `consume`이나 스윕이 그 이동을 마무리합니다. FileSystem에서 lease 기록 없이 남은 메시지는 기동할 때 `inbox/`로 돌아갑니다 |
| 오염 입력 격리 | 파싱 불가·필수 필드 누락·기한 초과·부적합 clientId 요청은 `dead/`로 이동하며 사유가 사이드카 파일로 남습니다. `requests/`에 놓인 심볼릭 링크도 따라가 읽지 않고 격리합니다 |
| 경로 탈출 차단 | `clientId`·`requestId`를 경로 성분으로 검증합니다. `../`가 섞인 값은 응답 경로를 벗어나지 못하고 격리됩니다. `responses/<clientId>`가 심볼릭 링크이면 그 요청을 실행하지 않고 격리합니다 |
| 무한 재시도 차단 | `nack`이 `requeue=true`여도 큐 정책의 `retry.limit`(등록되지 않은 큐는 5회)에 도달하면 DLQ로 강제 라우팅됩니다. `dlq.enabled`가 `false`인 큐에서는 파일로 저장하고 큐에서 제거합니다 |
| 이중 기동 차단 | 데몬은 저장소와 IPC 폴더를 잠급니다. 같은 경로를 쓰는 데몬이 이미 있으면 두 번째 데몬은 종료 코드 1로 끝납니다. 데몬이 강제로 끝나도 잠금은 운영체제가 풉니다 |
| 스키마 검증 | 큐별 규칙(`required`, `type`, `minLength` / `maxLength`, `minValue` / `maxValue`, `pattern`, `enum`, `custom`)으로 발행 시점에 거부합니다. 길이는 UTF-8의 바이트 수로 셉니다(한글 한 글자는 3바이트). Linux(libstdc++) 빌드에서는 역참조(`\1` 등)를 쓴 `pattern` 규칙이 1,000바이트를 넘는 값을 모두 거부합니다 |

### 운영·관측

- **상태 조회**: `status`로 큐별 `ready` / `inflight` / `delayed` / `dlq` 카운트와 적용 중인 정책을 확인합니다. 저장소를 읽지 못하면 0건이 아니라 오류로 응답합니다.
- **데몬 지표**: `metrics`로 요청 총계·성공·실패, 명령별 호출 수, 오류 분류(parse / validation / timeout / internal), 처리 시간(총합·평균·파싱·백엔드·응답 쓰기), 최대 대기 깊이를 확인합니다.
- **헬스 체크**: `health`는 백엔드를 건드리지 않으므로 컨테이너 헬스 프로브로 안전합니다. Docker 이미지에 `HEALTHCHECK`로 등록되어 있습니다. 다만 `health`의 성공은 요청 루프가 살아 있다는 뜻일 뿐, 저장소나 설정이 정상이라는 뜻은 아닙니다. 설정 파일이 없거나 JSON이 깨져도 데몬은 오류 로그 한 줄만 남기고 기본값(등록된 큐 0개)으로 기동하므로, 배포 직후 운영 큐의 `status` 응답에 `policy`가 있는지 확인하십시오.
- **정상 종료**: `SIGINT` / `SIGTERM`을 처리해 워커를 정지한 뒤 종료합니다.
- **로그**: 콘솔·파일 출력 레벨을 각각 설정하며, 명령행(`--write-console-log`, `--write-file-log`)으로도 조정합니다. 표준 출력을 파일이나 파이프로 받아도 로그가 바로 나오고, 로그를 받던 프로그램이 먼저 끝나도 데몬은 계속 실행됩니다. CLI도 그때 요청을 끝까지 처리하고 결과를 종료 코드로 알립니다.
- **감시 에이전트**: 선택 프로그램 `yirangmq-agent`가 큐와 데몬의 지표 변화를 규칙으로 감시해 파일로 남깁니다. 범위와 한계는 [감시 에이전트](#감시-에이전트-선택)를 참조하십시오.
- **직접 진단**: 브로커 프로토콜을 몰라도 `ls`와 `sqlite3`로 상태를 읽을 수 있습니다. 현장 대응에서 가장 실질적인 이점입니다.

### 검증 현황

단일 진입점은 `./test.sh`입니다. 단위 테스트 → 통합 시나리오 → 시연 장면을 순서대로 실행하고 집계합니다.

```bash
./test.sh                     # 전체 3단계
./test.sh --unit              # 단위만 (기본 19개 실행 파일, 에이전트를 빼면 13개, 목록은 --list로 확인)
./test.sh --integration       # 데몬 + CLI 종단 시나리오와 에이전트 시나리오만
./test.sh --demo              # 시연 장면만
./test.sh --list              # ctest 테스트 이름 열거
./test.sh --no-build          # 이미지 재빌드 없이 반복 실행
```

기본 엔진은 Docker이며 Linux/GCC 검증에 사용합니다. macOS에서도 `./build.sh --test`로 빌드·단위 테스트를 실행하거나 `./test.sh --local`로 세 단계를 모두 실행할 수 있습니다. 통합 시나리오는 Python 3 표준 라이브러리를 사용합니다.

직접 호출하려면:

```bash
ctest --test-dir build --output-on-failure --no-tests=error
cd docker && ./docker-compose.sh test          # 단위 + 통합 + wrapper
cd docker && ./docker-compose.sh demo          # 시연 (실행 중인 서비스에 붙는다)
```

| 스위트 | 대상 |
|--------|------|
| `TestSQLiteAdapter` / `TestFileSystemAdapter` / `TestHybridAdapter` | 백엔드별 저장·lease·재시도·DLQ 동작 |
| `TestBackendContract` | SQLite·FileSystem·Hybrid의 공통 동작과 SQLite·Hybrid의 DB 읽기 오류 처리를 검증하는 파라미터화 스위트 |
| `TestQueueManager` | lease 회수, 백오프 계산, TTL purge, 종료 |
| `TestMailboxHandler` | 요청 파싱, 명령 디스패치, 응답 생성, 격리 처리 |
| `TestMessageValidator` | 스키마 규칙 |
| `TestConfigurations` | 설정 로딩과 검증·폴백 |
| `TestFile` / `TestLogger` / `TestConverter` / `TestUtilities` | 공용 유틸리티, 메시지 ID, CLI의 인자 검사 |
| `TestThreadPool` | 워커 실행·종료와 잡 재등록 |
| `TestAgentRules` / `TestAgentWatcher` / `TestAgentEventQueue` / `TestAgentLoop` / `TestAgentProvider` / `TestAgentTools` | 감시 에이전트의 탐지 규칙, 큐 폴링, 이벤트 큐, 진단 루프, provider 연동(HTTP 전송은 대역 사용), MQ 도구 (`-DYIRANG_BUILD_AGENT=OFF`이면 빌드하지 않음) |

빌드에 등록된 단위·계약·에이전트 시험은 `./test.sh --list`로 확인합니다. macOS에서는 `/proc/self/mem`을 이용해 읽기 오류를 만드는 시험을, Linux의 root 계정에서는 디렉터리 쓰기 금지에 의존하는 시험을 건너뜁니다.

통합 드라이버 `Tests/integration_scenarios.py`는 실제 데몬·CLI와 파일 IPC를 사용하여 13개 시나리오를 백엔드 3종 × 폴링/이벤트 모드 × 정순/역순 2회로 실행합니다(156건). 매번 다른 큐에 ready/inflight/delayed/DLQ 메시지를 유지하고 각 시나리오 후 보존 여부를 검사합니다. 잘못된 요청·인자·설정, 다른 소유자와 lease, 중복 ACK, 가득 찬 큐, 재시도 소진과 재처리, 메타데이터와 폴더를 공유하는 큐의 지연 배달, TTL, 동시 소비, 정상 재시작, 기동 중 종료와 연속 종료 신호, 데몬 부재 시 타임아웃을 검증합니다. 이어서 메시지를 옮기던 중에 멈춘 저장소를 만들어 다시 기동한 데몬이 복구하는지(IT-17, Hybrid와 FileSystem 2건), 같은 저장소나 IPC 폴더로 띄운 두 번째 데몬이 기동을 거부하는지(IT-18, 백엔드 3종 3건) 확인하고, 감시 에이전트 시나리오 3개(IT-14~16)를 백엔드 3종으로 실행합니다(9건). 에이전트 시나리오는 `-DYIRANG_BUILD_AGENT=OFF` 빌드에서 건너뜁니다.

정상 종료 6건과 테스트 도구가 실패를 성공으로 오판하지 않는지 확인하는 프로토콜 대역 검사 7건을 별도로 실행합니다. 실제 정전과 장시간 부하 시험은 이 실행 범위에 포함하지 않습니다.

시연은 기본적으로 임시 디렉터리의 자체 SQLite 데몬을 사용합니다. `--attach`는 등록된 빈 큐에서만 시작하며 기존 데몬을 종료하거나 데이터를 초기화하지 않습니다. `--act`는 1~6만 허용하고, 장면 4·5는 각각 필요한 DLQ 메시지를 준비하고 정리하므로 단독 실행이 가능합니다. 자세한 조건은 [시연 README](Samples/yirangmq-demo/README.md)를 참조하십시오.

### 도입 전 알아야 할 한계

정직하게 적어 둡니다. 아래에 해당하면 다른 선택이 맞습니다.

- **단일 노드 전용.** 하나의 데이터 경로에는 데몬이 하나만 붙을 수 있고, 두 번째 데몬은 기동을 거부합니다. 잠금을 지원하지 않는 파일 시스템이나 잠금 파일을 열 수 없는 다른 계정에서는 막지 못하며, 그때는 오류 로그를 남깁니다. 멀티 디바이스 분산 메시징은 범위 밖입니다.
- **롱폴링이 없습니다.** `consume_next`는 즉시 반환하므로 소비자가 폴링 루프를 돌아야 하고, 폴링 간격이 곧 배달 지연의 하한이 됩니다.
- **요청 처리는 직렬입니다.** 요청 처리 워커가 하나이고 디렉터리 스캔 주기가 `pollIntervalMs`입니다. 초당 수천 건 규모의 처리량을 기대할 설계가 아니며, 오래 걸리는 요청 하나가 `health`를 포함한 뒤의 요청을 모두 기다리게 합니다.
- **호출자 하나의 처리량은 낮습니다.** 제공되는 `MailboxClient`는 응답을 50ms 간격으로 확인합니다. 순차 호출자 하나는 초당 약 17요청(폴링 모드 `pollIntervalMs` 100에서는 약 9요청)이 상한이고, 메시지 한 건의 발행·소비·확정에는 요청 세 번이 듭니다. 아래의 '초당 수십~수백 건'은 여러 호출자의 합계입니다(macOS arm64, SSD에서 측정).
- **FileSystem 저장소는 많이 쌓아 두는 곳이 아닙니다.** 남은 메시지가 많을수록 다른 큐의 요청이 오래 기다립니다. 큐마다 쌓을 수 있는 건수를 `filesystem.maxMessagesPerQueue`(기본 10,000건)로 제한하며, 이 값을 환경에 맞게 정하는 것은 운영자의 몫입니다. [FileSystem의 최대 건수](#filesystem의-최대-건수)에 측정값과 기준이 있습니다.
- **큐 런타임 등록이 없습니다.** 큐 정책과 스키마는 설정 파일에 정의하고 데몬을 재기동해야 반영됩니다.
- **하드 리얼타임·대용량 스트리밍에는 부적합합니다.** 파일 시스템 왕복과 fsync가 지연의 바닥을 결정합니다.
- **Docker 볼륨에서는 파일 이벤트가 전달되지 않습니다.** `useFolderWatcher`를 `false`로 두고 폴링 모드로 동작시켜야 합니다(제공되는 이미지는 이미 그렇게 설정됩니다).
- **정전 내구성은 대상 장비에서 확인해야 합니다.** 기본 SQLite 설정은 WAL과 `synchronous=FULL`이어서 데몬은 커밋을 디스크에 동기화한 뒤에 성공으로 답합니다. 그 대신 요청이 느려집니다. Docker Linux에서 요청 한 번이 `NORMAL`보다 2~3ms, `fsync`가 5ms 더 걸리게 만든 환경에서는 약 10ms 길었습니다. `batch_publish`는 메시지마다 커밋하므로 묶음이 크면 그만큼 오래 걸리고, 그동안 다른 요청이 기다립니다. 설정 파일에 `NORMAL`을 적어 둔 기존 설치는 그 값을 계속 씁니다. 프로세스 강제 종료는 시험했지만 실제 전원 차단, 대상 플래시 매체, 장시간 부하는 검증 범위에 없습니다.
- **시각은 벽시계 기준입니다.** lease 만료, 지연, TTL, 요청 기한이 모두 시스템 시각을 씁니다. RTC가 없거나 시각이 크게 보정되는 장비에서는 시각 동기가 끝난 뒤에 데몬과 클라이언트를 기동하십시오.
- **빈 큐 확인에도 파일 왕복이 일어납니다.** 롱폴링이 없으므로 소비자의 폴링 한 번이 요청·응답 파일 쓰기와 fsync를 일으킵니다. 플래시 저장장치에서는 폴링 간격을 업무가 허용하는 만큼 길게 잡으십시오.
- **접근 통제는 IPC 디렉터리의 권한뿐입니다.** `clientId`와 `consumerId`는 호출자가 적어 보내는 값입니다. 여러 계정의 프로세스가 섞이는 장비에서는 IPC 디렉터리의 소유권과 권한을 직접 설계해야 합니다.

반대로, 프로세스가 몇 개에서 수십 개이고 초당 수십~수백 건 규모이며 네트워크 스택을 쓸 수 없거나 쓰고 싶지 않은 단일 장비 환경이라면, 이 큐는 그 자리를 위해 만들어졌습니다.

---

## Docker

```bash
cd docker

# 서비스 관리
./docker-compose.sh up
./docker-compose.sh down
./docker-compose.sh logs -f
./docker-compose.sh status

# Publisher
./docker-compose.sh health
./docker-compose.sh metrics
./docker-compose.sh queue-status telemetry
./docker-compose.sh publish telemetry '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.5}'
./docker-compose.sh publish telemetry '{"deviceId":"sensor-01","timestamp":1700000000,"temp":25.5}' --target worker-01

# Consumer
./docker-compose.sh consume telemetry
./docker-compose.sh ack msg:telemetry:ABC123
./docker-compose.sh nack msg:telemetry:ABC123 --reason "error" --requeue
./docker-compose.sh list-dlq telemetry
./docker-compose.sh reprocess msg:telemetry:ABC123

# 테스트 / 정리
./docker-compose.sh test
./docker-compose.sh clean
```

runtime 이미지에는 데몬, CLI 2종, 시연 프로그램만 들어 있고 감시 에이전트는 포함하지 않습니다. 데이터·로그·IPC는 named volume(`yirangmq-data`, `yirangmq-logs`, `yirangmq-ipc`)에 보존됩니다. 다른 컨테이너를 `yirangmq-ipc`에 연결하면 그 프로세스도 같은 큐에 참여합니다 — 컨테이너 간 통신에도 네트워크가 필요하지 않습니다.

데몬은 환경 변수를 읽지 않습니다. 설정을 바꾸려면 직접 만든 파일을 `/app/main_mq_configuration.json` 위에 마운트하고(`docker/docker-compose.yml`에 예시가 있습니다), 그 파일의 `useFolderWatcher`는 이미지의 설정처럼 `false`로 두십시오.

---

## 빌드

```bash
./build.sh              # Release (기본)
./build.sh -d           # Debug
./build.sh -c           # Clean 빌드
./build.sh -j 8         # 병렬 작업 수
./build.sh -v ~/vcpkg   # vcpkg 경로 지정
./build.sh --test       # 빌드 후 테스트 실행
```

의존성은 vcpkg로 관리합니다 — `sqlite3`(SQLite 백엔드), `efsw`(파일 이벤트 감지), `lz4`(압축), `nlohmann-json`(JSON), `gtest`(테스트).

감시 에이전트는 기본으로 함께 빌드됩니다. 빼려면 CMake에 `-DYIRANG_BUILD_AGENT=OFF`를 줍니다(`build.sh`에는 이 옵션이 없으므로 `cmake`를 직접 호출합니다).

산출물:

```
build/
├── out/
│   ├── MainMQ                   # 데몬
│   ├── yirangmq-cli-publisher   # Publisher CLI
│   ├── yirangmq-cli-consumer    # Consumer CLI
│   ├── yirangmq-agent           # 감시 에이전트 (선택)
│   ├── yirangmq-demo-*          # 시연 프로세스 (sensor / worker / monitor)
│   ├── run-demo.sh              # 시연 실행 스크립트
│   ├── Test*                    # 테스트 실행 파일
│   ├── *.json                   # 설정 파일
│   └── agent_system_prompt.md   # 에이전트 시스템 프롬프트
└── lib/
    ├── libMainMQLib.a
    ├── libBackendAdapter.a
    ├── libMailboxClient.a
    ├── libUtilities.a
    └── ...
```

---

## 프로젝트 구조

```
yirang-message-queue/
├── MainMQ/                        # 데몬
│   ├── BackendAdapter/
│   │   ├── BackendAdapter.h       # 저장소 추상 인터페이스
│   │   ├── SQLiteAdapter.*        # 트랜잭션 기반, kv + msg_index
│   │   ├── FileSystemAdapter.*    # 디렉터리 상태 전이
│   │   └── HybridAdapter.*        # SQLite 인덱스 + 파일 payload
│   ├── MailboxHandler.*           # 파일 IPC 요청 처리
│   ├── QueueManager.*             # lease / retry / ttl 스윕 워커
│   ├── MessageValidator.*         # 큐별 스키마 검증
│   ├── Configurations.*           # 설정 로딩·검증
│   ├── main_mq_configuration.json
│   ├── sqlite_schema.sql
│   └── main.cpp
├── CommonLibrary/
│   ├── MailboxClient/             # 애플리케이션용 IPC 클라이언트
│   ├── Utilities/                 # Logger, File, Folder, FolderWatcher, Converter
│   ├── DataBase/                  # SQLite 래퍼
│   └── ThreadPool/                # 워커 스레드풀
├── MQAgent/                       # 감시 에이전트 (선택, YIRANG_BUILD_AGENT)
│   ├── AgentCore/                 # 탐지 규칙, 큐 폴링, 보고 기록, 진단 루프, MQ 도구
│   ├── agent_configuration.json
│   ├── agent_system_prompt.md
│   └── main.cpp
├── Samples/
│   ├── yirangmq-cli-publisher/
│   ├── yirangmq-cli-consumer/
│   └── yirangmq-demo/             # 시연용 sensor / worker / monitor
├── Tests/                         # gtest 스위트, integration_scenarios.py
├── docker/
│   ├── Dockerfile                 # builder / test-runner / integration-test / runtime
│   ├── docker-compose.yml
│   ├── docker-compose.sh
│   └── integration-test.sh
├── build.sh
├── test.sh                        # 단위 → 통합 → 시연 게이트
└── CMakeLists.txt
```

---

## Contributing

Issues와 PR을 환영합니다. 특히 임베디드·레거시 환경에서의 실제 사용 경험에 기반한 피드백을 환영합니다.

## License

MIT License

## Name

"Yi-Rang(이랑)"은 프로젝트 이름이자, 딸의 이름에서 유래했습니다.
