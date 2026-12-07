# jobstream-collector(Playwright)를 Airflow DAG에서 subprocess로 실행하기 위한 확장 이미지.
#
# 주의: apache/airflow:2.9.3 (태그에 파이썬 버전 없음) 은 Python 3.8 이미지.
# collector/common 은 requires-python >=3.12 라서 반드시 -python3.12 태그를 써야 함.
ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# FROM 이후에도 쓰려면 ARG 재선언 필요
ARG AIRFLOW_VERSION=2.9.3

# 브라우저를 유저 홈 캐시가 아니라 고정 경로에 설치 → 어떤 유저로 실행해도 찾을 수 있음
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/ms-playwright

# ── 1) OS 의존성 (root) ─────────────────────────────────────────
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 libcups2 libdrm2 \
        libxkbcommon0 libxcomposite1 libxdamage1 libxfixes3 libxrandr2 \
        libgbm1 libasound2 libpango-1.0-0 libcairo2 libxshmfence1 \
        libglib2.0-0 libx11-6 libxcb1 libxext6 fonts-liberation \
        libatomic1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p ${PLAYWRIGHT_BROWSERS_PATH} \
    && chown airflow:root ${PLAYWRIGHT_BROWSERS_PATH}

# ── 2) 파이썬 패키지 (airflow 유저 — 이 이미지는 root pip 금지) ──
USER airflow

COPY --chown=airflow:root packages/common /opt/build/packages/common
COPY --chown=airflow:root apps/collector  /opt/build/apps/collector

# apache-airflow 버전을 같이 고정해야 collector 의존성 때문에 airflow가 몰래 업/다운그레이드되지 않음
RUN pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        /opt/build/packages/common \
        /opt/build/apps/collector

# ── 3) Chromium 설치 (단계 분리 → 실패 시 어느 줄인지 로그에서 바로 보임) ──
RUN python -m playwright install chromium

# 빌드 시점 sanity check — import 안 되면 여기서 바로 빌드 실패
RUN python -c "import collector, common; print('collector import OK')"
