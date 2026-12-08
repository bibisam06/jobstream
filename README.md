# JobStream 🛰️

채용 공고를 수집(Playwright) → Kafka → 정제/적재하는 파이프라인을 만들며 배우는 학습용 프로젝트입니다.
uv 워크스페이스 기반 모노레포로 구성되어 있습니다.

## 구조

```
apps/
  collector/   채용 공고 크롤러 (구현 완료: saramin, wanted) + Kafka Producer (구현 완료)
  processor/   Kafka Consumer + DB 저장 + DLQ 처리 (구현 완료) / 정규화·기술스택 추출·검증 (TODO)
  api/         조회용 API (TODO)
  ml/          기술 스택 표준화 등 ML 실험 (TODO)
packages/common/  공유 스키마(JobPosting)·Kafka 설정·로거
database/schema.sql  companies / job_postings(embedding vector(1024) 포함) / tech_stacks / job_tech_map
airflow/dags/        매일 03시(KST) 크롤링 → 적재 품질 체크 → 메일 알림 DAG (구현 완료)
airflow/Dockerfile   Playwright + collector를 포함한 Airflow 확장 이미지
docker-compose.yml   Kafka(KRaft) / Kafka UI / Redis / Postgres(pgvector) / Airflow(webserver·scheduler·메타DB)
docker-compose.prod.yml  EC2 배포용 오버라이드
tests/               collector / processor 유닛 테스트
```

## 요구사항

- Python 3.12+
- [uv](https://docs.astral.sh/uv/)
- Docker / Docker Compose

## 설치

```bash
uv sync --all-packages
```

> uv 워크스페이스 멀티패키지 구조라서, 처음 받으면 `--all-packages` 옵션으로 전체를 동기화해야 `collector`/`processor`/`common` 패키지가 다 인식됩니다.

## 로컬 인프라 실행

```bash
cp .env.example .env              # 필요 시 값 수정 (로컬은 기본값으로도 동작)
docker compose up airflow-init    # 최초 1회: Airflow 메타DB 마이그레이션 + admin 계정 생성
docker compose up -d              # Kafka, Kafka UI, Redis, Postgres, Airflow 전체 기동
```

Airflow 없이 데이터 파이프라인만 띄우려면 서비스를 지정하면 됩니다.

```bash
docker compose up -d kafka kafka-ui redis postgres
```

기동 후 내 PC에서 아래 포트로 확인할 수 있습니다. (`docker-compose.yml`의 포트 매핑 기준)

- Kafka UI: `8080` 포트
- Airflow UI: `8081` 포트 (kafka-ui가 8080을 쓰고 있어서 8081로 매핑. 로그인 계정은 `airflow`, 비밀번호는 `.env`의 `AIRFLOW_ADMIN_PASSWORD`, 설정하지 않았다면 `docker-compose.yml`의 기본값)
- Kafka: 호스트에서는 `9092`, 컨테이너끼리는 `kafka:29092`
- Postgres: 호스트에서는 `5433` (컨테이너 내부 포트는 5432)
- Redis: `6379`

인프라를 내리려면 `docker compose down` (데이터 유지) 또는 `docker compose down -v` (볼륨까지 초기화 — 토픽/데이터 다 날아가니 주의!).

## DB 스키마 적용

```bash
docker compose exec -T postgres psql -U jobstream -d jobstream < database/schema.sql
```

## Collector 실행

### CLI로 실행 (파일/stdout 출력)

```bash
uv run --package jobstream-collector jobstream-collector --keyword "백엔드" --pages 2 --output data/saramin.jsonl
```

- `--source`: `saramin`(기본값) 또는 `wanted`
- `--keyword` (필수), `--pages` (기본 1)
- `--output` 생략 시 stdout으로 JSON Lines 출력
- `--headful`: 브라우저 UI를 띄워 디버깅

Playwright 브라우저가 설치되어 있지 않다면 최초 1회 `uv run playwright install chromium` 필요.

### Kafka로 바로 발행 (원티드 + 사람인 공통)

```bash
uv run --package jobstream-collector python -m collector.producer --keyword "백엔드" --pages 2
```

- `--keyword` (기본 `백엔드`), `--pages` (기본 2): 사람인 검색에만 쓰입니다. 원티드는 카테고리 기반이라 키워드를 쓰지 않습니다.
- 원티드 → 사람인 순으로 크롤링하며, 한 소스가 실패해도 다른 소스의 결과는 발행됩니다. 둘 다 실패하면 에러로 종료합니다.

크롤링한 공고를 `jobstream.crawl.raw` 토픽으로 발행합니다. 발행 전 `source`/`source_job_id`/`title`/`company_name` 필수값 검증을 거치고, `acks=all` + `enable.idempotence=True`로 유실/중복 없이 안전하게 발행됩니다.

## Processor(Consumer) 실행

```bash
uv run --package jobstream-processor python -m processor.consumer
```

- `jobstream.crawl.raw` 토픽을 구독해 PostgreSQL에 저장합니다.
- 저장이 성공한 메시지만 커밋하는 수동 커밋 방식이라, 처리 중 장애가 나도 메시지가 유실되지 않습니다.
- 파싱 실패/DB 저장 실패 메시지는 버리지 않고 `jobstream.crawl.dlq` 토픽으로 옮겨 파이프라인 전체가 멈추지 않게 합니다.

### JSONL 파일을 DB에 바로 적재 (Kafka 없이)

CLI로 저장한 JSON Lines 파일을 Kafka를 거치지 않고 바로 저장할 수 있습니다.

```bash
uv run --package jobstream-processor python -m processor.save_to_db --input data/saramin.jsonl
```

## Airflow 스케줄링

`jobstream_crawler_dag`([airflow/dags/job_ingestion.py](airflow/dags/job_ingestion.py))가 매일 03:00(KST)에 실행됩니다.

1. `run_crawler`: `collector.producer`로 원티드 + 사람인을 크롤링해 Kafka에 발행
2. `check_data_quality`: 최근 24시간 동안 `job_postings`에 새로 들어온 공고가 10건 미만이면 실패 처리 (크롤러 차단이나 Consumer 지연을 감지)
3. `report_success`: 성공 메일 발송 (실패 시에는 `email_on_failure`로 메일 발송)

- DB 적재는 상시 실행 중인 `processor.consumer`가 담당합니다. DAG를 돌리기 전에 Consumer가 떠 있어야 품질 체크를 통과합니다.
- 메일 알림을 쓰려면 `.env`에 `SMTP_USER`, `SMTP_PASSWORD`(Gmail 앱 비밀번호), `NOTIFY_EMAIL`을 설정하세요. 비어 있으면 알림만 건너뜁니다.

## 테스트

```bash
uv run pytest
```

## E2E 동작 확인 방법

1. `processor.consumer`를 먼저 띄워 대기시킵니다.
2. `collector.producer`를 실행해 크롤링 + 발행을 시작합니다.
3. Kafka UI(http://localhost:8080)에서 `jobstream.crawl.raw` / `jobstream.crawl.dlq` 토픽 메시지를 확인합니다.
4. PostgreSQL에서 저장 결과를 확인합니다.
   ```bash
   docker compose exec -T postgres psql -U jobstream -d jobstream -c "SELECT count(*) FROM job_postings;"
   ```

## AWS 배포 (예정)

지금은 준비물만 정리해둔 상태고, 실제 배포는 api까지 붙은 뒤 진행할 예정입니다.

- `docker-compose.prod.yml`: 로컬용 `docker-compose.yml` 위에 얹는 오버라이드. 재기동 정책 추가 + 비밀번호 기본값 제거(실수로 dev 기본값이 운영에 새는 것 방지)
- 배포 시 예상 순서:
  1. EC2에 Docker / Docker Compose 설치
  2. 보안그룹에서 SSH(22)·Airflow 웹서버(8081)만 본인 IP로 한정해서 열기 (그 외 포트는 막기)
  3. 리포 clone 후 `.env`에 실제 값(DB 비밀번호, SMTP 등) 설정
  4. `docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d postgres` 후 `database/schema.sql` 적용 (DAG 품질 체크가 `job_postings` 테이블을 조회하므로 먼저 적용)
  5. `docker compose -f docker-compose.yml -f docker-compose.prod.yml up airflow-init` (최초 1회)
  6. `docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d`

## 로드맵

- ~~**1주차**: collector(saramin) + 공유 스키마 + DB 스키마~~ ✅
- ~~**2주차**: collector(wanted 추가) + Kafka Producer/Consumer + DLQ 연동~~ ✅
- ~~**3주차**: Airflow DAG로 스케줄링 자동화 + 품질 체크/메일 알림~~ ✅
- **다음 주차**: processor의 normalizer/skill_extractor/validator, api, AWS 배포

각 TODO 위치는 해당 파일 상단 주석을 참고하세요.