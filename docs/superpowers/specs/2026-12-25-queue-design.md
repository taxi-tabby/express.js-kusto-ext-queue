# Queue 익스텐션 설계

날짜: 2026-12-25
상태: 승인됨 (2026-12-25), 구현됨, npm 에 0.1.0 으로 배포됨 (2026-12-25). 구현하며 바뀐 것까지 반영했다. 계획: [2026-12-25-queue.md](../plans/2026-12-25-queue.md)

## 목적

Express.js-Kusto 에서 Python 의 Celery 처럼 쓰는 작업 큐. 요청 안에서 끝낼 필요가 없는 일(메일, 이미지 변환, 보고서, 외부 API 호출)을
함수로 정의해 `delay()` 로 넘기면, 워커가 받아서 실행하고 실패하면 다시 시도한다. 코어는 수정하지 않는다.

지켜야 할 것:

- 넣은 작업을 잃지 않는다. 워커가 죽거나 서버를 끄면 다른 워커가 이어받는다.
- 웹 서버와 워커를 따로 띄울 수 있다. 한 프로세스로도 돈다.
- 설정 없이 개발할 수 있다. Redis 도 PostgreSQL 도 없으면 메모리에서 돈다.
- 브로커가 죽어도 요청이 멈추지 않는다. 짧은 시간 안에 오류를 받는다.

되면 안 되는 것: 작업이 조용히 사라지는 것, 연결이 끊겼다고 끝난 작업이 실패로 남는 것, 운영에서 모르는 사이 메모리 큐로 도는 것, 끝나지 않는 `stop()`.

## 사용 모습

```ts
// src/app/tasks/sendMail.ts
import { defineTask } from '@expressjs-kusto/queue';

export default defineTask({
    name: 'mail.send',
    retries: 5,
    timeout: '30s',
    async run({ to, subject }: { to: string; subject: string }, { signal, log }) {
        await mailer.send({ to, subject, signal });
    },
});

// src/app/extensions/queue.ts
import { queue } from '@expressjs-kusto/queue';
import sendMail from '../tasks/sendMail';
import makeReport from '../tasks/makeReport';

export default queue({
    broker: process.env.QUEUE_BROKER,   // redis://… 또는 postgres://…
    worker: process.env.QUEUE_WORKER,   // 없으면 모든 큐, 'off' 면 넣기만, 'heavy' 처럼 이름을 주면 그 큐만(쉼표로 여러 개)
    queues: { default: { concurrency: 5 }, heavy: { concurrency: 1 } },
    tasks: [sendMail, makeReport],
});

// 라우트
await sendMail.delay({ to: user.email, subject: '환영합니다' });
await sendMail.applyAsync({ to, subject }, { countdown: '3d', id: `trial-end-${user.id}` });

const report = await makeReport.delay({ month: '2026-12' });
res.status(202).json({ id: report.id });
// 나중에: await makeReport.asyncResult(id).status()  →  { state: 'started', progress: 40, … }
```

이어서, 모두 끝난 뒤, 한꺼번에:

```ts
await chain(download.s({ url }), resize.s({ width: 200 }), upload.s({ bucket })).delay();
await chord(pages.map((page) => render.s({ page })), merge.s({ name })).delay();

const mails = await group(users.map((u) => sendMail.s({ to: u.email, subject }))).delay();
await mails.status();   // { state: 'pending', progress: { done: 37, failed: 1, total: 100 }, … }
```

웹과 워커를 나눌 때는 같은 빌드를 환경 변수만 바꿔 두 번 띄운다. Celery 의 `celery -A proj worker -Q heavy` 에 해당한다.

```bash
QUEUE_WORKER=off   node dist/server.js              # 웹: 넣기만 한다
QUEUE_WORKER=heavy PORT=3001 node dist/server.js    # 워커: heavy 큐만 처리한다
```

## Celery 와 비교

| Celery | 여기 |
|---|---|
| `@app.task` | `defineTask({ name, run })` |
| `task.delay(…)` | `task.delay(data)` |
| `apply_async(countdown=, eta=, task_id=)` | `task.applyAsync(data, { countdown, eta, id })` |
| `autoretry_for`, `max_retries`, `retry_backoff`, `retry_jitter` | `retries`, `retryDelay` (두 배씩 늘고 무작위로 흩뜨린다) |
| `raise self.retry(countdown=600)` | `throw new Retry({ countdown: '10m' })` |
| `dont_autoretry_for` | `throw new NoRetry('없는 주소')` |
| `acks_late=False` (Celery 의 기본) | `once: true` |
| `soft_time_limit` | `timeout` |
| `time_limit` (프로세스를 죽인다) | 없음. JS 는 함수를 밖에서 멈출 수 없다 |
| `AsyncResult(id)` 의 `.state`, `.get(timeout=)`, `.revoke()`, `.forget()` | `task.asyncResult(id)` 의 `.status()`, `.get({ timeout })`, `.revoke()`, `.forget()` |
| `update_state(meta=…)` | `ctx.progress(value)` |
| `chain`, `group`, `chord`, `.s()` | 같은 이름. 앞 단계의 결과는 첫 인자가 아니라 `ctx.previous` 로 온다 |
| `GroupResult`, `completed_count()` | `group(…).delay()` 가 돌려주는 것 하나와 그 `status().progress` |
| `task_routes`, `-Q`, `-c` | 작업의 `queue`, `QUEUE_WORKER`, `queues.*.concurrency` |
| `rate_limit` (워커마다) | `queues.*.rateLimit` (모든 워커를 합쳐서) |
| 브로커: Redis, RabbitMQ | Redis, PostgreSQL, 메모리(개발·테스트) |
| `celery beat` | `@expressjs-kusto/schedule` ([주기 작업](#주기-작업)) |
| Flower | `status()` 와 bull-board |

일부러 다르게 한 것: Celery 는 기본으로 실행 직전에 완료 처리해서, 실행 도중 워커가 죽으면 그 작업을 다시 하지 않는다
(`acks_late` 와 `reject_on_worker_lost` 를 모두 켜야 다시 한다). 여기서는 다시 실행하는 쪽이 기본이다.
대신 **같은 작업이 두 번 실행될 수 있으므로** 작업은 두 번 돌아도 괜찮게 쓴다. 그럴 수 없는 작업에는 `once: true` 를 준다.

## 방식

| | 장점 | 단점 |
|---|---|---|
| **A. BullMQ 위에 Celery 모양을 얹는다 (선택)** | Redis 와 PostgreSQL 을 모두 쓴다. 이어 실행·속도 제한·진행률·대시보드가 이미 있다. 코어가 지원하는 Node 20 에서 돈다 | PostgreSQL 쪽은 2026-07-30 에 나온 새 기능이다. 직접 돌려 결함 하나를 찾았고 피해 가는 방법까지 확인했다([장애](#장애)). DB 트랜잭션 안에서 넣을 수 없다 |
| B. pg-boss | PostgreSQL 만으로 오래 쓰였다. 트랜잭션 안에서 넣을 수 있다(롤백하면 작업도 사라지는 것을 확인) | Node 22.12 이상. Redis 를 못 쓴다. 알림을 켜지 않으면 시작까지 약 2초 |
| C. Celery 규약(`celery-node`) | 실제 Python 워커가 작업을 받을 수 있다 | 마지막 배포가 2022-04 이고 옛 `ioredis` 4 를 쓴다 |
| D. 직접 구현 | 의존성이 없다 | 잠금과 장애 복구를 새로 만들고 검증해야 한다 |

"Celery 처럼" 을 Python 워커와의 연결이 아니라 쓰는 방식으로 이해했다. 작업 이름과 데이터를 BullMQ 작업에 그대로 넣으므로,
Python 워커가 필요해지면 BullMQ 의 Python 판을 붙일 길은 남는다(돌려 보지 않음).

## 확인한 사실

BullMQ 6.9.1 로 직접 돌렸다: Windows 의 PostgreSQL 19(Node 24), 그리고 구현의 첫 단계에서 GitHub CI(Linux)의
Redis 7(ioredis 6.2.0 과 Node 24, ioredis 5.11.1 과 Node 20)과 PostgreSQL 16. 달리 적지 않은 것은 두 브로커에서 같았다.

### 기본 동작

- 넣고 시작할 때까지 중앙값 3.2 ms. 작업 3,000개를 워커 프로세스 둘이 처리하다 하나를 강제로 죽여도 전부 실행됐고, 한 개만 두 번 돌았다.
- 큐를 넘나드는 3단계 이어 실행과 12개 묶음 뒤 합치기가 된다. 네 단계 중 첫 단계가 실패하면 나머지는 실행되지 않고 마지막까지 0.1초 만에 실패로 바뀐다.
  묶음에서 하나가 실패해도 나머지는 끝까지 실행된다. 도중에 다시 시도하거나 큐로 돌려보낸 단계도 앞 단계의 결과를 그대로 받는다.
- 묶음은 밖에서 몇 개가 끝났고 실패했는지 볼 수 있다. 2,000개 묶음은 넣는 데 1.1초, 모두 끝나는 데 5초 걸렸다. 빈 묶음은 바로 성공한다.
- 처리 중인 작업을 `moveToWait` 로 돌려놓으면 시도 횟수가 줄지 않는다. 신호를 무시하는 작업이 있어도 워커는 유예 뒤 0.35초 만에 닫혔고,
  다른 워커가 0.6초 뒤 이어받았다. `worker.close()` 만 부르면 진행 중인 작업을 한도 없이 기다린다.
- 60곳에서 동시에 같은 id 로 넣어도 한 번만 실행된다. 끝난 뒤에 다시 넣어도, 결과가 보관돼 있는 동안은 실행되지 않는다.
- 숫자뿐인 id 는 거절되고, `:` 가 든 id 는 경우에 따라 거절된다. 자동 id 는 1, 2, 3 이라 URL 에 쓰면 남의 것을 추측할 수 있다.
- 초당 5개 제한은 워커 둘을 합쳐 정확히 지켜졌다.
- 큐와 워커마다 연결을 따로 주면 큐 5개에 연결 20개다. `pg.Pool` 하나를 나눠 쓰면 큐 3개에 최대 7개, 넣기만 하면 3개다.
  다만 워커마다 알림용 연결 하나를 계속 차지하므로 풀이 작으면 멈춘다(큐 5개, 풀 5개에서 멈췄다).
- PostgreSQL 표는 따로 준비해야 한다(`runMigrations`). 세 곳에서 동시에 불러도 된다. `bullmq` 스키마에만 만들고 `public` 은 건드리지 않는다.
  Prisma 식 주소(`?schema=public&connection_limit=5`)를 그대로 받는다. PostgreSQL 13 이상이어야 한다.
- 큐 이름 앞에 서비스 이름을 붙이면(`shop.default`) 한 스키마를 함께 써도 섞이지 않는다. 이어 실행도 마찬가지다.
- bull-board 9.15.1 은 PostgreSQL 큐도 보여 준다(Express 5).
- 타입은 TypeScript 5.9 로 확인했다. 데이터나 결과에 `Date`, `bigint`, `Map`, `Buffer` 가 있으면 `defineTask` 에서 이유가 적힌 컴파일 오류가 된다.

### 장애

연결을 원하는 순간에 끊는 중계 서버를 끼워 확인했다.

- **완료를 기록하는 순간 연결이 끊기면, BullMQ 는 이미 끝난 작업을 실패로 적거나(다시 시도하지 않는 작업) 한 번 더 실행한다(다시 시도하는 작업).**
  끊긴 연결을 작업의 실패로 잘못 알기 때문이다. 연결 오류를 BullMQ 의 `ConnectionClosedError` 로 바꿔 던지는 `pg.Pool` 을 넘기면,
  기록이 도착하기 전과 후에 끊은 네 경우 모두 한 번만 실행되고 완료로 남았다.
- DB 가 5초, 20초, 34초 꺼진 사이에 끝난 작업도 돌아온 뒤 0.3초에서 1.4초 만에 완료로 기록됐다(1초마다 다시 기록하게 했을 때. 기본값이면 약 11초).
  잠금(30초)이 풀린 뒤 다른 워커가 먼저 가져가면 한 번 더 실행될 수 있다.
- DB 나 표가 없을 때 만든 BullMQ 객체는 DB 가 돌아와도 살아나지 않는다. 같은 풀로 다시 만들면 된다. Redis 에서는 저절로 살아난다.
- 연결이 끊겨 답을 못 받은 뒤 **같은 id 로 다시 넣어도 안전하다.** 작업 하나도, 이어 실행도, 같은 묶음을 30곳에서 동시에 넣어도 각각 한 번만 실행됐다.
- Redis 가 읽기 전용으로 바뀐 사이에 끝난 작업은 쓰기가 돌아온 뒤 0.1초 만에 완료로 기록됐다. 그동안 넣으면 `READONLY` 오류를 바로 받고, 그 작업은 나중에도 들어가지 않는다.
- Redis 연결이 없을 때 부른 `add()` 는 나중에 연결되면 몰래 들어간다. 그래서 연결이 준비된 것을 먼저 확인해야 한다.
- PostgreSQL 이 연결을 거절하면 `add()` 가 바로 실패한다. Redis 에 연결할 수 없으면 `add()` 는 끝나지 않는다(`enableOfflineQueue: false` 여도 같다).
  주소가 아예 응답하지 않으면 PostgreSQL 도 기다리기만 한다. `connectionTimeoutMillis` 와 "연결이 준비됐는지 먼저 묻기"로 둘 다 5초에 끊긴다.
- 실행 도중 워커가 죽은 작업은 다시 받을 때 `stalledCounter` 가 1 이다. 그래서 `once` 작업을 실행하지 않고 실패로 끝낼 수 있다.
- 잠금 30초·검사 30초(기본값)면 죽은 워커의 작업은 60초 뒤, 10초·5초면 10초 뒤 다시 실행된다.

### 그대로 쓰면 걸리는 것

- 여러 작업을 한꺼번에 넣는 `FlowProducer.addBulk` 는 DB 가 꺼져 있어도 성공한 것처럼 돌아온다. `add` 는 오류를 던진다.
- 오래된 기록은 같은 큐의 다른 작업이 같은 방식(완료 또는 실패)으로 끝날 때에만 지워진다. 직접 `clean()` 으로 청소하면, 기다리는 다음 단계가 받을 결과까지 사라진다(PostgreSQL).
- 돌려놓은 작업은 PostgreSQL 에서 줄 맨 뒤로 간다. `changePriority({ priority: 0, lifo: true })` 를 이어 부르면 맨 앞으로 온다. Redis 는 처음부터 맨 앞이고, 불러도 같다.
- 이어 실행의 앞 단계만 지우면 다음 단계가 그 결과 없이 실행된다.
- `bigint` 나 순환 구조를 돌려주면 이미 끝난 일을 실패로 보고 다시 실행한다. `Date` 는 말없이 문자열이 된다.
- `pg.Pool` 을 넘기면 스키마는 늘 `bullmq` 다. 다른 이름을 쓸 수 없다.
- PostgreSQL 은 값을 `jsonb` 로 저장한다. NUL 문자나 반쪽 서로게이트가 든 문자열을 거절하는데(Redis 는 받는다), 결과에 들어 있으면 이미 끝난 일을 다시 실행한다. 객체의 키 순서도 유지되지 않는다.
- `worker.pause()` 를 부른 뒤에도 작업이 넘어온다(36개 중 6개에서 8개). 멈추는 중에 받은 작업은 바로 돌려놓아야 한다.
- `await` 없이 여러 번 부른 `updateProgress` 는 PostgreSQL 에서 순서가 뒤바뀐다(1부터 8까지 부르면 2, 4, 7 등이 남았다).
- 표가 이미 있어도 `CREATE` 권한이 없는 계정으로는 `runMigrations` 가 실패한다. 표를 쓸 권한만 있으면 나머지는 모두 동작한다.

코어 0.2.12 는 schedule 설계에서 확인한 것과 같다. 익스텐션용 종료 훅이 없고, `kusto extensions build` 가 활성화 파일을 읽지만 `onInit` 은 부르지 않으며,
작업은 정적 import 로 넘겨야 한다.

## 결정

### 연결과 시작

| 항목 | 결정 | 이유 |
|---|---|---|
| 작업과 브로커 연결 | `queue({ tasks })` 가 만들어질 때 각 작업에 자신을 묶는다. 라우트는 작업 파일만 import 한다. 묶이지 않은 작업의 `delay()` 는 이유를 적은 오류 | Celery 의 `app` 순환 import 문제가 생기지 않는다 |
| 연결 시점 | 서버가 listen 할 때 역할과 상관없이 연결한다. 그전에 넣으면 그때 연결한다. 파일을 읽을 때는 연결하지 않는다 | 틀린 비밀번호를 첫 요청이 아니라 시작 로그에서 안다. 빌드가 활성화 파일을 읽는다 |
| 워커 시작 | 서버가 listen 하면 시작하고 `server.close` 가 불리면 새 작업을 받지 않는다(schedule 과 같은 방식) | 스크립트와 빌드가 작업을 가져가지 않는다 |
| 워커 전용 프로세스 | 같은 서버다. HTTP 도 열린다 | 번들이 하나뿐이고, `/healthz` 와 메트릭을 그대로 쓴다 |
| `broker` 가 없을 때 | `NODE_ENV=production` 이면 부팅을 거절하고, 아니면 메모리로 돌며 로그로 알린다. `'memory'` 라고 직접 적으면 운영에서도 허용 | 환경 변수 하나를 빠뜨려 작업을 잃는 일을 막는다 |
| 설정 오류와 장애 | 설정 오류(주소 형식, 없는 큐 이름, 빠진 `ioredis`·`pg` 패키지, 메모리 브로커에 일부 큐만 처리하는 `worker`)는 모아서 한 번에 부팅 거절. 작업과 큐의 정의는 파일을 읽을 때, `broker` 와 `worker` 는 `onInit` 에서 검사한다(환경 변수 없이 도는 빌드가 실패하지 않게). 브로커 연결 실패는 로그를 남기고 계속 다시 연결 | 큐가 죽었다고 웹 서버까지 못 뜨면 장애가 커진다 |
| 브로커가 없을 때 시작 | 연결하고 표를 만드는 데 성공한 뒤에만 BullMQ 객체를 만든다. 준비에 실패한 객체는 버리고 다시 만든다. 다시 연결하는 간격은 1초에서 10초까지 늘리되, 답을 기다리는 호출이 있으면 1초로 한다. `stop()` 뒤에는 누가 부를 때만 연결한다 | DB 없이 만든 객체는 살아나지 않는다. 주소가 틀렸을 수 있으므로 끝없이 1초마다 두드리지 않는다 |
| PostgreSQL | 프로세스마다 풀 하나: 처리하는 큐 수 + 4. 표는 처음 연결할 때 익스텐션이 시간 제한 없는 별도의 연결로 만든다(BullMQ 의 새 버전은 고칠 것이 많을 수 있다). 주소에 `pgbouncer=true` 가 있으면 거절하고 직접 연결 주소를 요구 | DB 연결을 아끼고 배포 단계를 늘리지 않는다. 스키마를 만들 권한이 없어도 표가 이미 있으면 그대로 쓴다. 알림(`LISTEN`)은 PgBouncer 의 트랜잭션 풀링에서 동작하지 않는다 |
| Redis | 넣기와 처리에 연결을 따로 쓴다: 넣는 데 하나, 일하는 동안 하나와 큐마다 하나. 메모리 정책이 `noeviction` 이 아니면 로그로 경고한다 | 캐시로 쓰던 Redis 는 메모리가 차면 작업을 말없이 지운다 |
| 이름 공간 | `namespace: 'shop'` 이면 큐 이름이 `shop.default` 가 된다. 기본은 없음. 큐와 이름 공간에는 소문자, 숫자, `_`, `-` 만 | 여러 서비스나 스테이징이 한 브로커를 쓰면 나눠야 한다. 두 브로커에서 방법이 같고 대시보드에도 그대로 보인다 |

### 실행

| 항목 | 결정 | 이유 |
|---|---|---|
| 넣기 | 연결이 준비된 것을 확인한 뒤에 넣는다. 도중에 끊기면 같은 id 로 다시 넣고, 모두 합쳐 최대 5초 뒤 오류를 던진다. 보낸 뒤 답을 못 받은 채 끝났으면 들어갔는지 알 수 없다고 적는다 | 요청이 멈추지 않는다. 확인 없이 부르면, 오류를 받은 작업이 연결이 돌아온 뒤 몰래 들어갈 수 있다 |
| 끝난 작업의 기록 | 연결 오류를 BullMQ 가 알아보는 종류로 바꿔 1초마다 다시 기록하게 한다. Redis 가 잠시 아무것도 받지 않으면(읽기 전용으로 바뀜, 시작하는 중, 복제본이나 디스크 문제로 쓰기 금지) 다시 연결해 보낸다 | 그대로 두면 끝난 작업이 실패로 남거나 한 번 더 실행된다 |
| 다시 시도 | 기본 `retries: 0`. 정하면 `retryDelay`(기본 5초)부터 두 배씩, 최대 1시간. 실제 대기는 그 절반에서 전체 사이의 무작위 | 실패한 일을 모르고 반복하지 않는다. Celery 도 기본은 다시 하지 않는다 |
| `Retry`, `NoRetry` | `Retry` 는 이번 대기 시간만 정하고 `retries` 횟수에 든다. 남은 횟수가 없으면 그대로 실패이고, 로그에 이유를 적는다. `NoRetry` 는 바로 실패로 끝낸다 | 429 의 `Retry-After` 를 따르고, 가망 없는 일은 되풀이하지 않는다 |
| `once: true` | 한 번 시작한 작업은 다시 실행하지 않는다. 워커가 죽었거나 종료 유예를 넘겼으면 되돌리지 않고 실패로 남기고, 오류에 "끝났는지 알 수 없다"고 적는다. 그 뒤에 대시보드에서 사람이 다시 실행하면 돈다. `retries` 와 함께 쓰면 설정 오류 | 결제 승인처럼 두 번 하면 안 되는 일이 있다. `retries: 0` 만으로는 워커가 죽었을 때의 재실행을 막지 못한다 |
| 시간 제한 | `timeout` 이 지나면 `signal` 을 abort 하고 5초 안에 스스로 끝나기를 기다린 뒤 실패로 확정한다. 신호를 무시해 남은 함수는 로그로 알린다 | 끝까지 기다리면 멈춘 작업이 자리를 영원히 차지한다 |
| 시간 제한이 없는 작업 | 기본은 제한 없음. 15분을 넘기면 경고 로그, 그 뒤로 두 배 간격 | 긴 작업을 말없이 끊지도, 멈춘 작업을 조용히 두지도 않는다 |
| 멈추는 중의 성공 | 유예가 끝나 `signal` 이 abort 된 뒤에 함수가 그냥 돌아오면 성공으로 보지 않고 큐로 돌려보낸다. 다시 실행할 수 없는 `once` 작업만 성공으로 본다 | 반복문을 중간에 끊고 돌아온 것인지 일을 끝낸 것인지 알 수 없다. 덜 된 일을 끝난 것으로 적느니 한 번 더 한다 |
| 어느 정의를 따르나 | `retries`, `retryDelay`, `timeout`, `once` 는 넣은 쪽이 아니라 실행하는 워커의 코드를 따른다 | 코드를 고쳐 배포하면 이미 줄에 있던 작업에도 적용된다. Celery 도 같다 |
| 죽은 워커 | 잠금 30초, 검사 15초. 늦어도 약 45초 뒤 다시 실행한다. 같은 작업이 네 번째로 프로세스와 함께 죽으면 실패로 확정 | 프로세스를 죽이는 작업이 모든 워커를 차례로 죽이지 않게 한다 |
| 모르는 작업 | 실패 처리하지 않고 되돌려 놓는다. 10초에서 시작해 10분까지 늘리며, 모르는 프로세스가 처음 받은 때부터 하루 동안. 그 뒤에는 실패. 아무 프로세스도 돌지 않은 시간만으로는 포기하지 않는다 | 배포 중에는 새 서버가 넣은 작업을 옛 워커가 받을 수 있다 |

### 데이터와 기록

| 항목 | 결정 | 이유 |
|---|---|---|
| 데이터와 결과 | JSON 으로 바꿨다 되돌려도 같은 값만(진행 값도 같다). `Date`, `bigint`, 함수가 든 값은 컴파일 오류이고 실행 중에도 검사한다. NUL 문자와 반쪽 서로게이트도 거절한다. 결과가 JSON 이 아니면 다시 시도하지 않고 실패로 끝내며 "일은 끝났지만 결과를 저장할 수 없다"고 적는다. 메모리 브로커도 JSON 으로 바꿨다 되돌린다 | 운영에서만 `Date` 가 문자열로 바뀌거나, 결과 때문에 메일이 두 번 나가는 일을 막는다 |
| id | 기본은 UUID. 직접 주면 같은 작업 안에서 하나만 들어가고, 이미 있으면 그 작업을 가리키는 객체를 돌려준다. 저장할 때는 `작업 이름/인코딩한 id`. 200자까지이고 줄바꿈 같은 제어 문자는 거절한다 | 번호 id 는 추측된다. 다른 작업의 같은 id 와 섞이지 않고, `:` 와 숫자 id 도 쓸 수 있다. id 는 로그에 적히므로 줄바꿈이 있으면 다른 줄처럼 보인다 |
| 보관 | 완료 1시간, 실패 7일. 바꿀 수 있다. 개수 제한은 두지 않는다. 기간이 지난 기록은 아직 남아 있어도 없는 것으로 본다: `status()` 는 `null`, 같은 id 도 다시 들어간다. 그 큐를 처리하는 프로세스가 1분마다 지우되, 기다리는 다음 단계의 입력은 남긴다 | 같은 id 를 막는 힘이 처리량에 따라 달라지면 안 된다. 지우지 않으면 드물게 쓰는 큐에 작업의 데이터가 끝없이 남는다 |
| 실패한 id | 보관하는 동안은 다시 들어가지 않는다. 고친 뒤 다시 하려면 `forget()` 으로 기록을 지우고 넣는다 | 서버 여러 대가 같은 id 로 넣을 때, 먼저 들어가 실패한 것이 다시 실행되면 안 된다 |
| 모르는 id | `status()` 는 `null` | Celery 는 `PENDING` 을 돌려줘 없는 작업과 구분되지 않는다 |
| `get()` | 상태를 주기적으로 물어 기다린다(50ms 에서 500ms 까지). 제한 시간 필수 | 전용 연결이 필요 없고 연결이 끊겨도 이어진다. 가끔 쓰는 기능이다 |
| 진행 값 | 한 번에 하나씩 저장하고, 저장하는 동안 여러 번 부르면 마지막 값만 남긴다 | 순서가 뒤바뀌지 않고, 반복문에서 불러도 브로커에 부담을 주지 않는다 |
| 로그 | 실패한 시도는 Warn, 마지막 실패는 Error, 원인(`cause`)까지. 작업의 시작과 성공은 Debug. **데이터는 남기지 않는다.** 브로커 주소의 비밀번호는 가린다. 로거가 던지면 콘솔에 쓰고 넘어간다 | 데이터에는 메일 주소 같은 개인정보가 들어간다. 성공은 1분에 수천 번일 수 있다. 로그 때문에 작업이 실패하면 안 된다 |
| 신호 처리기 | 설치하지 않는다 | 코어와 같은 원칙 |

### 이어 실행과 묶음

| 항목 | 결정 | 이유 |
|---|---|---|
| `group` | 결과를 모으는 단계 하나를 안에서 뒤에 붙인다(첫 작업과 같은 큐에서 돈다). 모두 끝날 때까지 기다리고, 하나라도 실패했으면 실패로 끝내며 몇 개가 왜 실패했는지 적는다 | 모두 들어가거나 하나도 들어가지 않는다. 진행 상황과 결과를 한 객체로 볼 수 있다 |
| `chord` | 앞 작업이 하나라도 실패하면 마지막 작업은 실행되지 않고 바로 실패한다 | Celery 와 같다 |
| `chain` 안의 `group` | 맨 앞에만 올 수 있다. 다른 자리면 바로 오류. 중간에 나눠야 하면 작업 안에서 `chord` 를 부른다 | BullMQ 의 작업은 다음 단계를 하나만 가질 수 있다 |
| id | `chain`, `group`, `chord` 에는 직접 정할 수 없다. 여러 서버에서 한 번만 만들려면 id 를 준 `once` 작업 하나가 안에서 만든다([주기 작업](#주기-작업)) | 단계마다 기록이 지워지는 때가 달라, 같은 id 를 다시 쓰면 어디까지 새로 실행할지 분명하지 않다 |
| 크기 | 이어지는 단계는 500개, 한 번에 넣는 작업은 모두 합쳐 1만 개까지. 넘으면 바로 오류. 넣는 제한 시간은 5초에 단계마다 5ms 를 더한다 | 전부 한 번에 넣기 때문이다. PostgreSQL 은 개수의 제곱에 비례해 느려진다(2천 개 1초, 1만 개 10초). 더 많으면 작업 안에서 나눠 넣는다 |
| 빠진 단계 | 앞 단계가 몇 개인지 적어 두고 결과의 수와 비교한다. 모자라면 다시 시도하지 않고 실패로 끝낸다 | 대시보드에서 앞 단계 하나를 지우면 BullMQ 는 그 결과 없이 다음 단계를 실행한다 |
| 취소 | 통째로만 한다. 한 작업이라도 실행 중이면 아무것도 지우지 않는다. 다음 단계가 있는 작업 하나만 취소하거나 기록을 지우려 하면 오류 | 앞 단계만 지우면 다음 단계가 그 결과 없이 실행된다 |

## 공개 API

`defineTask(options)`

| | | 기본값 |
|---|---|---|
| `name` | 하나뿐인 이름. `a-z A-Z 0-9 _ . -` | 필수 |
| `run(data, ctx)` | 할 일. 돌려준 값이 결과다 | 필수 |
| `queue` | 들어갈 큐. `queues` 에 있어야 한다(`default` 는 적지 않아도 있다) | `default` |
| `retries`, `retryDelay` | 다시 시도하는 횟수와 첫 대기 | `0`, `'5s'` |
| `timeout` | 한 번의 시도에 주는 시간 | 없음 |
| `once` | 시작한 뒤에는 어떤 이유로도 다시 실행하지 않는다 | `false` |

`ctx`: `id`, `attempt`(1부터), `previous`(앞 단계의 결과. `group` 뒤라면 순서대로 담은 배열), `signal`, `progress(value)`, `log`.
`progress()` 는 기록하지 못해도 던지지 않고 로그만 남긴다. 브로커가 없어도 5초까지만 기다린다. 진행 표시 때문에 일이 실패하거나 `timeout` 에 걸리면 안 된다.

작업 객체: `delay(data)`, `applyAsync(data, { countdown | eta, id })`, `s(data)`, `asyncResult(id)`.

`delay()`, `applyAsync()`, `asyncResult(id)` 는 모두 같은 객체를 돌려준다.

| | |
|---|---|
| `id` | |
| `status()` | `{ state, attempts, progress, result, error, enqueuedAt, startedAt, finishedAt }` 또는 `null` |
| `get({ timeout })` | 끝날 때까지 기다려 결과를 돌려준다. 실패했거나, 없는 id 이거나, 시간이 지나면 던진다 |
| `revoke()` | 지웠으면 `true`. 실행 중이거나 끝났거나 없으면 `false`. 다음 시도를 기다리는 작업은 지워진다 |
| `forget()` | 끝난 작업의 기록을 지워 id 를 다시 쓸 수 있게 한다. 앞의 것까지 모두 끝나지 않았으면 `false` |

`state` 는 `pending`(예약과 앞 단계 대기 포함), `started`, `retry`, `success`, `failure`.
앞 단계를 기다리는 동안 `progress` 는 그 단계들의 `{ done, failed, total }` 이다.
앞 단계가 실패해서 실행되지 못한 작업의 `error` 에는 처음 실패한 작업의 이름과 이유를 적는다. BullMQ 는 바로 앞 작업의 번호만 알려 주므로 따라가서 찾는다.

`s(data)`, `chain(…)`, `chord(앞 작업들, 마지막)`, `group([…])` 은 모두 같은 종류의 객체(`Signature`)를 돌려주므로 서로 안에 넣을 수 있고, `delay()` 로 시작한다. `chain` 과 `chord` 는 마지막 작업의 객체를, `group` 은 묶음 전체의 객체를 돌려준다.
`group` 의 `get()` 은 결과를 순서대로 담은 배열이고, 나중에 id 로 찾을 때는 `group.asyncResult(id)` 를 쓴다. 빈 `group` 은 바로 성공하고 결과는 `[]` 다.
묶음의 id 는 어느 `queue()` 의 것인지 말하지 않는다. 한 프로세스에 여럿이면 모두에게 동시에 묻는다. 한 브로커가 없어도 다른 쪽의 묶음은 바로 찾는다.

`queue(options)`: `tasks`(필수), `broker`, `worker`, `queues: { [이름]: { concurrency = 5, rateLimit?: { max, per } } }`, `keep: { completed, failed }`, `namespace`.
돌려주는 것: `start()`, `stop(grace?)`, `status()`(큐마다 `waiting`, `active`, `delayed`, `failed`),
`queues()`(대시보드용 BullMQ `Queue` 목록을 연결이 준비된 뒤 돌려준다. 메모리면 빈 배열).

시간 표기는 schedule 과 같다: `'500ms'` `'30s'` `'10m'` `'3d'`, 숫자는 ms 이고 1000 미만은 거절. `stop()` 만은 1000 미만의 숫자도 받고(`stop(0)`),
말이 안 되는 값이면 던지지 않고 기본 유예를 쓰며 경고한다. 던지면 아무것도 멈추지 않기 때문이다.

## 종료

`stop(grace?)` 는 schedule 의 `stop()` 과 같은 계약이다. 새 작업을 받지 않고 진행 중인 작업을 기다린다. 유예(`SHUTDOWN_DRAIN_MS`, 없으면 25초)가
끝나면 `signal` 을 abort 하고 최대 1초 더 기다린 뒤, 남은 작업을 큐로 돌려보낸다. 돌려보낸 작업은 시도 횟수를 쓰지 않고, 줄 맨 앞에서 다른 워커를 기다린다.
abort 뒤에 값을 돌려준 작업도 돌려보낸다. 일을 마쳤는지 도중에 그만뒀는지 알 수 없기 때문이다(`once` 작업은 완료로 적는다).
모두 스스로 끝났으면 `true`. 두 번째로 부르면 같은 답을 받고, 유예가 더 짧으면 그만큼 앞당겨진다. 브로커가 응답하지 않아도 유예 + 3초 안에 반드시 끝난다(그때 남은 작업은 잠금이 풀린 뒤 다시 실행된다).

`stop()` 뒤에도 넣기는 된다. `drain()` 중인 요청이 `delay()` 를 부를 수 있기 때문이다. 메모리 브로커는 돌려보낼 곳이 없으므로 남은 작업 수를 경고로 남긴다.

브로커와의 연결 때문에 프로세스가 끝나지 않는 일은 없게 한다. 넣기만 하는 스크립트는 저절로 끝나고, `stop()` 뒤에는 일하던 연결이 모두 닫힌다.
답을 기다리는 동안은 살아 있다. `queues()` 로 받은 BullMQ 의 큐에 직접 물었을 때도 그렇다.
`stop()` 없이 `server.close()` 만 불러도 실행 중인 작업이 끝나는 대로 닫는다. 서버 없이 `start()` 를 직접 부른 프로세스는 `stop()` 까지 살아 있다
(일만 하는 프로세스. 메모리 브로커는 예외로, 붙잡지 않는다).

README 에는 익스텐션을 함께 쓰는 종료 함수 하나를 싣는다. 쓰지 않는 익스텐션의 줄은 지운다.

```ts
await Promise.all([tasks.stop(), jobs.stop(), app.drain()]);
while (sockets.clientCount > 0) await wait(100);
await wait(1000);
await app.stop();
process.exit(0);
```

## 주기 작업

따로 만들지 않는다. `@expressjs-kusto/schedule` 이 `celery beat` 역할을 한다. 정해진 시각에 작업을 넣기만 하면 되고,
id 를 예정 시각으로 정하면 서버가 몇 대든 한 번만 들어간다. schedule 혼자서는 서버마다 실행되는 문제도 이것으로 풀린다.
워커 전용 프로세스도 서버라서 schedule 의 작업이 거기서도 돈다. 이 방법을 쓰지 않는 작업은 schedule 의 `enabled` 로 한 곳에서만 켠다.

```ts
export default defineJob({
    name: 'daily-report',
    cron: '0 3 * * *',
    timeout: '1m',
    async run({ scheduledAt }) {
        const time = scheduledAt.toISOString();
        await startReport.applyAsync({ time }, { id: time });
    },
});

// 여러 단계로 된 일은 once 작업 하나가 시작한다. 두 번 만들어지지 않는다.
export const startReport = defineTask({
    name: 'report.start',
    once: true,
    async run({ time }: { time: string }) {
        const pages = [1, 2, 3];
        await chord(pages.map((page) => renderPage.s({ time, page })), mergePages.s({ time })).delay();
    },
});
```

## 구성

- `types.ts` — 코어 계약 사본과 공개 타입. `errors.ts` — `Retry`, `NoRetry`, `ResultError`, `BrokerError`
- `defineTask.ts` — 작업 객체와 데이터·결과의 타입 검사. `result.ts` — `delay()` 가 돌려주는 객체
- `canvas.ts` — `chain`, `group`, `chord` 를 브로커와 무관한 트리 구조로 바꾼다(마지막 단계가 뿌리)
- `definition.ts` — 설정 검증. 모든 문제를 모아 한 번에 보고
- `queueExtension.ts` — `queue()`. `server.ts` — 서버의 listen 과 close 따라가기
- `app.ts` — 작업과 브로커를 잇는다: 넣기, 조회, 취소. `shift.ts` — 시작에서 `stop()` 까지의 한 차례
- `runner.ts` — 시도 한 번: 시간 제한, 중단, 결과 판정(성공·다시·실패·되돌리기), 로그. 모든 브로커가 함께 쓴다
- `brokers/broker.ts` — 브로커의 인터페이스: 넣기(트리째), 조회, 취소, 지우기, 개수, 처리 시작과 정지. 연결은 필요할 때 스스로 한다. `brokers/memory.ts` — 메모리
- `brokers/bullmq.ts`, `brokers/bullWorking.ts` — BullMQ 로 넣고 묻는 쪽과 처리하는 쪽. Redis 와 PostgreSQL 이 다른 것은 `brokers/link.ts` 의 인터페이스 뒤,
  `brokers/redis.ts` 와 `brokers/postgres.ts` 에 있다. `brokers/drivers.ts` — `bullmq`, `ioredis`, `pg` 를 쓸 때 불러온다
- 나머지는 작은 도구: `duration`, `json`, `log`, `thrown`, `timing`, `wait`

패키지: `@expressjs-kusto/queue`, 저장소 `taxi-tabby/express.js-kusto-ext-queue`(공개), MIT, Node 20 이상, CommonJS.
의존성은 `bullmq 6.9.1` 로 고정한다. 공개되지 않은 부분에도 기대므로(아래 구현 메모) 새 버전은 시험을 거쳐 올린다.
선택 peer 는 `ioredis ^5.4.2 || ^6` 과 `pg ^8.13`: 조용해진 연결을 알아채는 기능이 있는 가장 낮은 버전이고, CI 에서도 함께 돌린다.
나머지 틀(jest, CI, 스크립트)은 다른 익스텐션과 같다.
라우터 메서드는 추가하지 않는다.

## 테스트

- 브로커 계약 테스트 하나를 메모리, Redis, PostgreSQL 에 똑같이 돌린다. 저장소의 CI(Linux)가 실제 서버로 돌린다. Node 버전마다 서버가 다르다:
  Node 20 은 Redis 6.2 와 PostgreSQL 14, 22 는 7 과 16, 24 는 8 과 18, 26 은 Valkey 8 과 17. PostgreSQL 13 과 15 는 한 번 돌려 보았다.
- 장애: 워커 프로세스 강제 종료, 브로커가 처음부터 없을 때와 도중에 꺼졌다 켜질 때, 넣는 순간과 완료를 기록하는 순간의 연결 끊김,
  Redis 가 여러 이유로 쓰기를 거절할 때, 오류를 받은 작업이 나중에 몰래 들어가지 않는지, 열린 채 남는 연결이 없는지.
- 코어 0.2.12 의 임시 사본에서 개발 모드, Docker 이미지, 웹과 워커를 나눈 실행, 작업 도중 SIGTERM, 데이터베이스 없는 서비스, 다른 다섯 익스텐션과 함께.
- README 의 예제는 모두 실제로 돌린다. bull-board 와 schedule 예제 포함.

## 범위 밖 (0.1.0)

우선순위, 만료(`expires`), RabbitMQ 와 SQS, Redis Cluster, 실제 Celery 와의 호환, 함수 강제 종료, 자체 관리 화면, 작업별 동시 실행 수(큐를 나눈다),
실행 중인 작업과 이미 시작된 묶음의 취소, DB 트랜잭션 안에서 넣기(커밋한 뒤 `delay()` 를 부른다).

## 구현 메모

시험하면서 알게 된 BullMQ 6.9.1 의 사용법이다. 시험 코드는 남기지 않으므로 여기에 적는다.

- **풀:** `options: '-c search_path=bullmq'`, `connectionTimeoutMillis: 5000`. 표는 `runMigrations(client, 'bullmq')`.
  BullMQ 의 객체는 저마다 풀에 듣는 함수를 더하고 닫혀도 지우지 않는다. 그래서 풀을 `Proxy` 로 감싸 넘기고, 듣는 일은 익스텐션이 한 번만 한다.
- **연결 오류:** 풀의 `query` 도 거기서 바꾼다. `pg` 의 `DatabaseError` 이고 SQLSTATE 가 08, 40, 53, 57, 58 로 시작하지 않으며 25006 도 아니면 그대로 던지고,
  나머지는 모두 `new ConnectionClosedError(메시지, 원인)` 으로 바꾼다. 워커에는 `runRetryDelay: 1000`.
- **Redis:** 넣는 연결은 `enableOfflineQueue: false`, `maxRetriesPerRequest: 0`(끊기면 기다리던 명령이 바로 오류가 된다). 처리하는 연결은 `maxRetriesPerRequest: null`.
  BullMQ 는 객체마다 듣는 함수의 한도(`setMaxListeners`)를 조금씩 늘린다. 한도 없음을 뜻하는 0 이 그러면 3 이 되어 Node.js 가 경고하므로 `Infinity` 로 둔다.
  처리하는 쪽은 `reconnectOnError` 에서 지나갈 거절(`READONLY`, `LOADING`, `MASTERDOWN`, `NOREPLICAS`, `MISCONF` 등)이면 2 를 돌려준다(다시 연결하고 그 명령을 다시 보낸다).
  넣는 쪽은 다음 시도 전에 스스로 다시 연결한다. 넣는 쪽 객체에 `skipVersionCheck: true` 를 주면 콘솔 경고가 사라진다.
- **Redis 의 닫기:** 워커가 멈추면 BullMQ 는 작업을 기다리던 연결을 닫은 뒤에 다시 열 때가 있고, 그것은 아무도 닫지 않는다. 그래서 닫힌 워커의 연결은 다시 연결하지 못하게 한다.
  응답이 없는 서버에는 `disconnectTimeout`(500ms) 만큼만 기다린다. 프로세스는 그 뒤에야 끝날 수 있다.
  `ioredis` 는 닫힌 소켓을 새 소켓이 생길 때까지 들고 있다. 그사이 `disconnect()` 를 부르면 이미 끝난 소켓이 끝나기를 이 시간만큼 기다린다(BullMQ 는 워커를 닫으면서 연결을 다시 열기도 한다).
  그래서 닫힐 때 `connector.stream` 을 비운다. 다시 연결하려고 기다리는 연결은 6.2 전까지 끝났다고 알리지 않으므로 직접 끝낸다.
  `ioredis` 5 는 끊긴 뒤에도 `socketTimeout` 의 타이머를 남긴다. 프로세스가 15초 늦게 끝나고, 그사이 새로 한 연결이 끊긴다. 연결이 닫힐 때 직접 지운다.
- **Redis 의 첫 연결:** 넣는 연결은 `lazyConnect` 로 만들어 `connect()` 를 한 번씩 부른다. 한 번 열린 뒤에만, 그리고 누가 쓰는 동안에만 `retryStrategy` 가 스스로 다시 연결한다.
  `tasks.queues()` 를 받아 간 쪽은 언제 쓸지 알 수 없으므로, 그 뒤로는 늘 다시 연결한다. 그래도 프로세스가 끝나는 것은 막지 않는다.
  `ioredis` 5.4 는 비밀번호가 틀려도 잠깐 `ready` 가 된다. 그래서 `INFO` 의 답까지 받아야 연결된 것으로 본다.
- **스크립트가 끝나는 때:** 넣는 연결의 소켓은 `unref()` 해 두고, 답을 기다리는 명령이 있는 동안에만 `ref()` 한다. 모든 명령이 지나는 `sendCommand` 에서 센다.
- **조용해진 연결:** 끊겼다는 소식 없이 답만 오지 않는 연결은 15초 뒤에 버리고 새로 연결한다. Redis 는 `socketTimeout`(`ioredis` 5.4.2 부터 안정적), PostgreSQL 은 질의마다 주는
  `query_timeout`(`pg` 8.13 부터). 없으면 운영체제가 알아챌 때까지 약 15분 동안 완료를 기록하지 못하고, 그사이 다른 워커가 같은 작업을 다시 실행한다.
  넣는 연결과 첫 응답에도, 익스텐션이 직접 보내는 질의에도 건다. 뒤의 서버가 꺼진 프록시는 연결은 받고 아무 답도 하지 않는다. 마이그레이션만은 오래 걸릴 수 있어 걸지 않는다.
- **빌려준 연결의 오류:** `pg.Pool` 은 빌려준 동안 그 연결의 `error` 를 듣지 않는다. 아무도 듣지 않으면 프로세스가 죽으므로, 연결될 때마다 듣는 이를 붙인다.
- **오류에 붙는 비밀번호:** `ioredis` 는 6.1 전까지 거절된 `AUTH` 명령을 인자까지 오류에 붙인다(`error.command`). 호출한 쪽에 넘기기 전에 뗀다.
- **되돌리기:** `await job.moveToWait(token); await job.changePriority({ priority: 0, lifo: true }); throw new WaitingError();`
- **모르는 작업:** `await job.moveToDelayed(시각, token); throw new DelayedError();` 시도 횟수는 그대로고 `attemptsStarted` 만 는다.
  이 수에는 `stop()` 이 되돌린 시작도, 앞 시도의 시작도 들어 있다. 그래서 처음 받은 시각과 그때의 수를 작업의 로그에 적어 두고 거기서부터 하루와 횟수를 잰다.
  시도마다 새로 적으므로, 실패한 뒤 사람이 다시 실행하면 다시 하루를 기다린다.
- **지우기:** BullMQ 의 `remove()` 는 상태를 보지 않는다. 물어본 뒤에 실행돼 끝난 작업의 기록까지 지운다. 그래서 상태를 지우는 순간에 함께 확인한다.
  Redis 에서는 `removeJob` 스크립트 앞에 확인을 붙인 것을 따로 등록한다. PostgreSQL 에서는 앞 단계까지 모두 `FOR UPDATE SKIP LOCKED` 로 잡고, 하나라도 못 잡으면(시작되거나 기록되는 중이다) 지우지 않는다.
  기다리지 않으므로 서로 맞물려 멈추는 일이 없다.
- **일찍 실패한 묶음 지우기:** `chord` 는 하나가 실패하면 바로 실패하지만 나머지는 계속 돈다. BullMQ 는 끝나지 않은 앞 단계 쪽으로만 잠금을 찾으므로, 실패한 `chord` 아래에서 도는 작업을 보지 못하고 지운다.
  그래서 끝까지 내려가며 직접 본다. `forget()` 은 앞의 것까지 모두 끝났을 때만, `revoke()` 는 아무 깊이에서도 도는 것이 없을 때만 지운다.
- **같은 id 다시 쓰기:** 기간이 지난 기록을 지우고 넣는다. 다른 프로세스가 마침 그것을 지우는 중이면 못 지우는데, 그대로 넣으면 BullMQ 는 id 가 있다고 보고 오류 없이 넣지 않는다.
  그래서 없어질 때까지 다시 본다. 2.5초가 지나면 넣지 못했다는 오류를 낸다.
- **멈추기:** `worker.close()` 를 부르지 않는다. 닫히기 시작한 워커는 기록에 실패해도 다시 하지 않고, 연결 오류를 작업의 실패로 적는다.
  `worker.pause()` 로 새 작업만 막고(브로커가 없으면 끝나지 않으므로 기다리지 않는다), 공개 메서드 `processJob` 을 감싸 기록까지 끝난 것을 센 뒤 `close(true)` 로 닫는다.
  `close(true)` 뒤에는 아무것도 기록하지 않으므로 남은 작업은 잠금이 풀린 뒤 다른 워커가 받는다.
- **조용한 재시도:** 기록하다 만난 연결 오류를 BullMQ 는 `error` 이벤트 없이 되풀이한다. 그래서 풀과 연결에서 직접 듣고 로그로 알린다.
- **워커의 주 반복:** `autorun: false` 로 만들어 `run()` 을 기다린다. 멈추지 않았는데 끝나거나 거절되면 그 워커는 죽은 것이므로 새로 만든다.
  `new Worker` 는 옵션을 확인하기 전에 연결부터 연다. 옵션을 거절하면 그 연결은 아무도 닫지 않으므로 직접 닫는다.
- **실행하지 않고 실패하는 작업:** `job.deferredFailure` 에 이유가 있다(`child … failed`, `job stalled more than allowable limit`). `processJob` 전에 바꾸면 바꾼 글이 저장된다.
- **묶음을 Redis 에 넣기:** `FlowProducer.add` 는 MULTI 의 답 가운데 맨 앞(뿌리) 것만 본다. 서버가 잊은 스크립트(`SCRIPT FLUSH`, 다른 서버로 바뀜, 7.4 부터는 다른 것에 밀려남)가 하나라도 있으면
  그 단계만 빠진 채 성공으로 돌아온다. 그래서 묶음을 넣기 전에 `SCRIPT EXISTS` 로 물어 없는 것을 올리고, 답을 모두 확인한다. PostgreSQL 은 함수 하나라서 전부 들어가거나 하나도 들어가지 않는다.
- **앞 단계의 결과:** 끝날 때 다음 단계 쪽에 따로 저장된다. 앞 단계의 기록이 `removeOnComplete` 의 기간이 지나 지워져도 남는다.
- **지난 기록 지우기:** Redis 에서는 `clean()` 을 쓴다. 부를 때마다 이벤트가 하나씩 쌓이므로 지울 것이 있는지 먼저 센다. PostgreSQL 의 `clean()` 은 다음 단계가 받을 결과까지 지우므로,
  BullMQ 가 기간을 적용할 때처럼 `job` 표에서만 지운다. 비교는 서버가 한다. 물어본 뒤에 같은 id 로 새 작업이 들어왔을 수 있기 때문이다.
- **뜻이 있는 오류:** BullMQ 는 `WaitingError`, `DelayedError` 같은 이름과 `bullmq:rateLimitExceeded` 라는 문구의 오류를 실패로 적지 않고 작업을 곧바로 되돌린다. 작업이 던진 오류는 이름과 문구를 바꿔 넘긴다.
- **데이터가 없는 작업:** PostgreSQL 은 `null` 을 `{}` 로 돌려준다. 작업의 옵션에 표시(`kusto`)를 함께 저장한다. 앞 단계의 수도 넣어, 빠진 것이 있는지 알고, 없으면 결과를 묻지 않는다(작은 작업이 2,500개/초에서 3,200개/초).
- **중단된 `once`:** `stalledCounter` 는 대시보드에서 다시 실행해도 줄지 않는다. 그래서 중단될 때마다 그 수를 작업의 로그에 적고, 적힌 수면 사람이 다시 실행한 것으로 본다. 로그는 두 브로커에서 모두 남는다(실패 기록은 PostgreSQL 이 지운다).
- **대기 시간과 횟수:** 던지기 직전에 `job.opts.attempts = job.attemptsMade + 2`, `job.opts.backoff = { type: 'fixed', delay }` 로 바꾸면 그대로 따른다. 저장되지는 않는다. 끝내려면 `UnrecoverableError` 를 던진다.
- **이어 실행:** `FlowProducer.add` 하나로 넣는다. 단계에는 `failParentOnFailure`, `group` 의 작업에는 `ignoreDependencyOnFailure` 를 준다.
  앞 단계의 id 는 `<id>.p1`, `.p2`, …, 묶음의 작업은 `<id>.0`, `.1`, … 이고 순서는 이 번호로 맞춘다. 결과는 `getChildrenValues()`, 실패는 `getIgnoredChildrenFailures()`, 개수는 `getDependenciesCount()`.
- **실패의 근원:** 이어 실행이 실패하면 `failedReason` 이 `child <큐>:<id> failed` 다. 이 모양이 아닌 이유가 나올 때까지 따라간다.
- **타입:** 아래처럼 하면 이유가 적힌 컴파일 오류가 난다. `any` 와 `unknown` 은 통과시키고 실행 중에 검사한다.

```ts
type NotJson = Date | bigint | symbol | ((...a: any[]) => unknown) | Map<any, any> | Set<any> | RegExp | Uint8Array | Error;
type JsonOnly<T> = unknown extends T ? T : T extends string | number | boolean | null | undefined | void ? T
    : T extends NotJson ? never : T extends object ? { [K in keyof T]: JsonOnly<T[K]> } : never;
type Check<T, Message extends string> = [T] extends [JsonOnly<T>] ? unknown : { run: Message };
declare function defineTask<D, R>(options: TaskOptions<D, R> & Check<D, '…'> & Check<R, '…'>): Task<D, R>;
```

## 함께 바꿀 것

- schedule 과 socket 의 README: 종료 함수에 queue 한 줄. schedule 의 "여러 서버" 절에 위 방법을 소개.
- 코어 문서의 익스텐션 소개: 프레임워크 세션에 요청.
