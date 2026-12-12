# 👗 Lookalike (Snap-Match) — 듀프족을 위한 AI 패션 이미지 검색 플랫폼

> **"비슷한 옷, 더 싸게"** — 이미지 한 장으로 유사 패션 상품을 찾고 최저가 5개 쇼핑몰을 한 번에 비교합니다.

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.109.0-009688?style=flat-square&logo=fastapi)](https://fastapi.tiangolo.com)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.11.0-005571?style=flat-square&logo=elasticsearch)](https://elastic.co)
[![Airflow](https://img.shields.io/badge/Airflow-2.10.4-017CEE?style=flat-square&logo=apacheairflow)](https://airflow.apache.org)
[![Spark](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?style=flat-square&logo=apachespark)](https://spark.apache.org)
[![Kafka](https://img.shields.io/badge/Kafka-7.5.0-231F20?style=flat-square&logo=apachekafka)](https://kafka.apache.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker)](https://docker.com)
[![GCP](https://img.shields.io/badge/GCP-Cloud_VM-4285F4?style=flat-square&logo=googlecloud)](https://cloud.google.com)

---

## 🧑‍🤝‍🧑 팀명: **Lookalike**

### 👑 팀장  
- **한대성** (Lead DE · Data Engineer · Pipeline Architect): 아키텍처 설계, Docker 인프라, Airflow · Spark 설계 및 튜닝, Kafka 운영 파이프라인, CI/CD, Core FastAPI 백엔드, 프로젝트 전체 총괄

### 🌱 팀원  
- **박주언** (Data Engineer · ETL): 크롤러 개발, Spark 전처리, HDFS 적재, ERD 설계, Naver API 연동
- **이주형** (ML Engineer · MLOps): AI 모델 스택 선정, YOLOv11 파인튜닝, VLM(LLaVA) 학습·프롬프트 설계, ML 파이프라인-Airflow DAG 최종 연결
- **정수아** (AI Researcher · Vector Search): YOLOv11 파인튜닝, 이미지 처리 파이프라인, Fashion-CLIP/SBERT 임베딩 검색 로직 구현(FastAPI ML Serving), Vector search(Late Fusion-RRF)
  
### 🗓 프로젝트 기간  
**2026년 01월 12일 ~ 2026년 03월 11일**  
**서비스 URL**: https://lookalike.duckdns.org

> [!IMPORTANT]
> **🕒 무료서버로 인한 한시적 운영 안내 (2026.03 ~ 2026.06)**
> - **운영 시간**: 평일 09:00 ~ 20:00 (KST)
> - **참고**: 서버 자원 절약을 위해 주말 및 야간에는 서비스가 제한될 수 있습니다.


---

## 🏆 수상

> **멀티캠퍼스 K-Digital Training · 데이터 엔지니어 부트캠프**  
> 문제해결 프로젝트 경진대회 **최우수상** — 2026.03.13

<div align="center">
  <img src="docs/award_certificate.png" width="500" alt="최우수상 상장">
</div>

---

## 📋 프로젝트 개요

### 주제
**AI 패션 이미지 검색 기반 듀프 쇼핑 최저가 비교 서비스**

### 📚 배경 및 차별점
현대 소비자의 구매 패턴은 **'듀프(Dupe) 소비'** 로 진화하고 있습니다. 에이블리 사례에서 확인되듯 듀프족의 등장은 SPA 시장을 전년 대비 2배 이상 성장시켰습니다. 그러나 기존 네이버 렌즈 등 범용 이미지 검색은 패션 도메인에 특화되지 않아 정확도가 낮고, 가격 비교 연동 서비스가 전무합니다.

| 구분 | 기존 서비스 (네이버 렌즈 등) | **Lookalike** |
|---|---|---|
| **도메인 특화** | 범용 이미지 검색 | 패션 특화 (YOLOv11 + Fashion-CLIP) |
| **검색 방식** | 이미지 단독 | 이미지 + 텍스트 Late Fusion (이미지 70% · 텍스트 30%) |
| **가격 비교** | 미제공 | 실시간 최저가 5개 쇼핑몰 비교 (Naver 쇼핑 API) |
| **텍스트 이해** | 미제공 | VLM(LLaVA) 상품 설명 생성 + SBERT 임베딩 |
| **파이프라인** | N/A | 수집부터 ML 추론·적재까지 Airflow DAG 하나로 자동화 |

### 🎯 핵심 목표
1. **도메인 특화 검색**: YOLOv11 객체 탐지와 Fashion-CLIP 기반 유사도 탐색
2. **복합 검색 (Late Fusion)**: 이미지 + 텍스트 동시 입력 최적화
3. **완전 자동화 파이프라인**: Airflow DAG 한 번 실행으로 수집부터 ML 추론·적재까지 처리 (현재 정기 스케줄 없이 수동 트리거, 실패 시 Slack 알림)
4. **대규모 분산 아키텍처**: 4개 코어망 통합 (API, 데이터 파이프라인, ML 추론, 관제망)

---

## 📁 프로젝트 구조

```text
lookalike-project/
├── .github/workflows/             # ci.yml(린트·테스트) / deploy.yml(CI 통과 후 GCP 배포)
├── docs/                          # 📚 시스템 가이드 및 매뉴얼 (하단 링크 참조)
├── data-pipeline/                 # 🔧 데이터 엔지니어링 및 파이프라인
│   ├── airflow/                   # DAG(fashion_total_pipeline)·태스크·함수, 실패 시 Slack 알림
│   ├── crawlers/                  # 브랜드별 크롤러 (8seconds·musinsa·topten·uniqlo·zara)
│   ├── database/                  # 초기 스키마 스크립트
│   ├── elasticsearch/             # ES 적재 유틸
│   ├── filebeat/                  # 컨테이너 로그 → Kafka 수집 설정
│   └── spark/jobs/                # 브랜드 배치(batch_common.py + 브랜드별 설정), 네이버 최저가 잡
├── ml-models/                     # 🤖 머신러닝 추론
│   ├── api/                       # ML 전용 FastAPI (YOLO 탐지, Fashion-CLIP·SBERT 임베딩, RRF 융합)
│   ├── search-evaluation/         # 검색 품질 평가 케이스
│   └── weights/                   # 파인튜닝된 YOLOv11 가중치 (best.pt)
├── web/                           # 🌐 코어 백엔드 및 웹 프론트엔드
│   ├── backend/
│   │   ├── app/
│   │   │   ├── config/            # 환경 변수 설정(pydantic-settings), OAuth·로깅 설정
│   │   │   ├── core/              # Elasticsearch 연결·인덱스 설정
│   │   │   ├── models/            # Pydantic 요청/응답 모델
│   │   │   ├── routers/           # `/api/*` 엔드포인트 (관리자 API는 require_admin 의존성으로 보호)
│   │   │   └── services/          # 검색·이미지·로그/메트릭 수집, Slack 알림, 자동 복구
│   │   ├── tests/                 # 인증·권한 회귀 테스트 (pytest)
│   │   ├── requirements.txt
│   │   └── requirements-dev.txt   # 테스트·린트 전용 의존성
│   ├── frontend/                  # Jinja2 SSR 템플릿 및 정적 자산
│   └── nginx/                     # 리버스 프록시·TLS 설정
├── scripts/                       # 🛠️ 기동·상태 확인·DB 적재 쉘 스크립트
├── .env.example                   # 환경 변수 템플릿
├── Dockerfile.*                   # fastapi / ml.fastapi / airflow 이미지 (모두 Python 3.11)
├── docker-compose.yml             # 전체 서비스 정의 (포트는 기본 127.0.0.1 바인딩)
├── docker-compose.dev.yml         # 로컬 개발용 오버라이드 (코드 마운트 + --reload)
└── docker-compose.gpu.yml         # GPU 오버라이드
```

---

## 🏗️ 시스템 아키텍처 및 기술 스택

### 1. 시스템 아키텍처 구성도
```text
┌──────────────────────────────────────────────────────────────────────┐
│  ① 배치 데이터 파이프라인  (Airflow DAG · 수동 트리거 실행)           │
│                                                                      │
│  Airflow → Crawlers×5 → Hadoop HDFS → Spark ETL                     │
│       → PostgreSQL / MongoDB                                         │
│       → YOLOv11 → Fashion-CLIP → ES (image_embedding)               │
│       → VLM(LLaVA) → SBERT    → ES (text_embedding)                 │
│       → Naver 쇼핑 API → PostgreSQL (최저가)                         │
└──────────────────────────────────────────────────────────────────────┘
┌──────────────────────────────────────────────────────────────────────┐
│  ② 실시간 서비스 레이어                                               │
│                                                                      │
│  사용자 → Main FastAPI → ML FastAPI (GPU)                            │
│       → [이미지만] Fashion-CLIP → ES KNN                             │
│       → [텍스트만] SBERT → ES KNN                                    │
│       → [복합]     이미지·텍스트 각각 ES KNN → RRF 융합(0.7 : 0.3)  │
│       → 상품 정보 조회 (PostgreSQL + Naver API) → 결과 반환           │
└──────────────────────────────────────────────────────────────────────┘
┌──────────────────────────────────────────────────────────────────────┐
│  ③ 운영 모니터링 (어드민 전용)                                        │
│                                                                      │
│  Filebeat → Kafka → KafkaLogConsumer → ES → 어드민 대시보드          │
│  Docker SDK Fallback (Kafka 장애 시 자동 전환)                        │
│  Slack 알람 + Auto-Recovery (docker.restart() 자동 실행)             │
└──────────────────────────────────────────────────────────────────────┘
```

### 2. 주요 기술 스택

| 분류 | 기술 스택 | 역할 |
|---|---|---|
| **AI / ML** | YOLOv11, Fashion-CLIP, VLM(LLaVA), SBERT | 객체 탐지, 이미지/텍스트 벡터화, 자연어 설명 생성 |
| **Data Pipeline** | Apache Airflow, Hadoop HDFS, PySpark, Kafka | 9단계 자동화 워크플로우, 분산 전처리, 실시간 스트리밍 |
| **Service / DB** | FastAPI (Main/ML), PostgreSQL, MongoDB, Elasticsearch, Redis | 비동기 API, 트랜잭션 DB, NoSQL, kNN 벡터 검색, 세션 관리 |
| **Infra** | GCP Compute Engine(운영 배포), AWS EC2 g4dn.xlarge(개발 기간 GPU), Docker Compose, GitHub Actions | 컨테이너 오케스트레이션, GPU 가속, CI/CD |

---

## 🔧 주요 기능

- **이미지 검색**: 의류 사진 업로드 → YOLOv11 배경 제거 → Fashion-CLIP 벡터 변환 → Elasticsearch KNN으로 유사 상품 상위 6개 반환
- **텍스트 검색**: 자연어 입력(예: "오버사이즈 베이지 린넨 셔츠") → SBERT 의미 벡터로 KNN 검색
- **복합 검색 (Late Fusion)**: 이미지 + 텍스트 동시 입력 시, 이미지·텍스트 KNN 검색 결과의 순위를 RRF(Reciprocal Rank Fusion)로 가중 결합(이미지 0.7 · 텍스트 0.3)하여 시각적 유사도와 텍스트 의도를 동시 반영
- **최저가 비교**: Naver 쇼핑 API로 유사 상품별 최저가 5개 쇼핑몰 실시간 조회 후 가격 오름차순 반환
- **운영 모니터링**: 어드민 대시보드를 통한 컨테이너 자원 메트릭 및 실시간 에러 로그 관측

---

## 🚀 시작하기 & 실행 방법

본 클러스터는 Build-once 전략이 적용되어 최초 빌드 이후 초고속 부팅(Fast Boot)을 지원합니다.

### 1. 사전 요구사항
* **Docker & Docker Compose** (v2.20+)
* **NVIDIA GPU** (VRAM 16GB 권장) + NVIDIA Container Toolkit

### 2. 환경 변수 설정
```bash
cp .env.example .env
# .env 파일 내 포트, 시크릿 키, NAVER API KEY 등 필수 정보 입력
```

### 3. 클러스터 실행
```bash
# 전체 서비스 백그라운드 구동
docker compose up -d --build

# GPU 오버라이드 기동 시
docker compose -f docker-compose.yml -f docker-compose.gpu.yml up -d

# 로컬 개발: 웹 코드를 마운트하고 --reload로 즉시 반영
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d
```
- 운영 `fastapi` 이미지에는 `web/` 코드가 포함됩니다. 코드 변경은 `docker compose up -d --build fastapi`로 반영합니다(배포 워크플로가 자동 처리).
- 웹 백엔드는 Docker 소켓에 직접 접근하지 않고, 허용된 API(컨테이너 조회·로그·재시작)만 통과시키는 `docker-socket-proxy`를 거칩니다.

### 4. 데이터베이스 및 배치 초기화
```bash
# 초기 RDBMS 데이터베이스 스키마 및 마이그레이션 적재
bash scripts/apply_db_changes.sh

# 배치 파이프라인 수동 트리거 (정기 스케줄 없음, Airflow UI 또는 CLI)
docker exec airflow-scheduler-main airflow dags trigger fashion_total_pipeline
```
- 상세 설정 및 개별 컨테이너 구동 방법은 `docs/SETUP.md`를 참고하세요.

### 5. 관리 화면 접속 (SSH 터널)
모든 포트는 기본적으로 서버 내부(`127.0.0.1`)에만 열려 있습니다. Airflow·Kibana·Spark UI 등은 SSH 터널로 접속합니다.
```bash
# 예: 로컬 8080 → 서버 Airflow 웹서버
ssh -L 8080:localhost:${AIRFLOW_WEBSERVER_PORT} <서버>
```
로컬 개발에서 다른 기기의 접근이 필요하면 `.env`에 `BIND_ADDR=0.0.0.0`을 지정합니다.

### 6. 테스트·정적 검사
PR과 `dev` 푸시마다 GitHub Actions(`ci.yml`)가 실행하며, 통과해야 `main` 배포가 진행됩니다.
```bash
pip install -r web/backend/requirements-dev.txt
ruff check --select E9,F63,F7,F82 .
cd web/backend && python -m pytest tests -q
```

---

## 🐛 트러블슈팅 및 성능 최적화

| 항목 | 개선 사항 및 해결 방법 |
|---|---|
| **어드민 대시보드 로딩 개선** | 순차 조회로 20초 걸리던 병목을 `asyncio.gather()` 병렬화와 Redis 캐시(TTL 25초)로 100ms 이하(200배)로 개선 |
| **ES CPU 부하 완화** | 단건 인덱싱 로직을 Kafka 버퍼 단위 Bulk(50건) 호출로 변경 및 `refresh_interval` 조절로 부하를 91%에서 30%대로 감소 |
| **로그망 장애 복원 (SPOF)**| Kafka 장애 지연 시 로그 통신이 두절되는 현상을 방어하기 위해 Docker SDK Fallback 이중 회선 라우팅망 구축 |
| **ML VRAM OOM 통제**| T4 16GB 서버에서 ML 모델 동시 로드로 뻗는 문제를 Airflow 타임스케줄링 격리 및 `empty_cache()` 처리로 방어 |
| **크롤링 차단 우회**| ZARA 등 React SPA 쇼핑몰 봇 차단을 Selenium Headless, 랜덤 딜레이, 마우스 시뮬레이션 복합 대응으로 뚫어냄 |

*(추가 상세 내용 및 FastAPI 이벤트 룹 디버그 로깅은 `docs/admin/troubleshooting.md` 참고)*

---

## 👨‍💻 개발자 노트

### 알려진 한계 사항 및 자원 확보 시 개선 방향

| 기능 / 구성 요소 | 제약 상황 (자원 한계) | 자원 확보 시 개선 방향 |
|---|---|---|
| **LLaVA 모델 크기** | VRAM 부족으로 7B 모델만 사용 가능. 13B 이상 로드 불가 → 색상·소재 세분화 정확도 저하 | GPT-4o Vision / Gemini API 전환으로 로컬 VRAM 의존 제거 |
| **Spark Executor 메모리** | RAM 부족으로 executor-memory 1g, driver-memory 1g로 하향. 대용량 데이터 처리 시 OOM Killer로 Executor 강제 종료 | EMR / Glue 이관 또는 다중 EC2 Spot Instance 클러스터로 전환 |
| **HDFS Replication Factor** | 디스크 공간 부족으로 Replication Factor 3 → 1로 강제 축소. 데이터 유실 위험 내재 | S3 전환 시 내장 11-nine 내구성으로 자동 해결 |
| **Kafka 단일 브로커** | RAM 부족으로 Kafka 브로커 1개만 운영. 파티션 Replication 불가 → 단일 장애점(SPOF) 내재. Fallback으로 보완했으나 근본 해결은 아님 | 3-브로커 클러스터 또는 MSK(Managed Kafka)로 전환, ISR Replication Factor 3 적용 |
| **ES JVM Heap** | 권장 Heap(RAM의 50%)인 7GB 할당 불가. 2GB로 축소 운영 → GC Pause 빈발, KNN 검색 응답 지연 간헐적 발생 | OpenSearch Serverless 또는 전용 ES 노드 분리로 Heap 충분히 확보 |
| **Airflow 전용 DB 격리** | RAM 부족으로 Airflow 메타 DB를 서비스용 PostgreSQL과 공유. DB 부하 중첩 시 Airflow 스케줄러 지연 발생 | Airflow 전용 PostgreSQL 컨테이너 분리 또는 RDS 사용 |
| **YOLOv11 배치 추론 크기** | VRAM 공유 부담으로 `batch_size=4`로 제한. 이론상 최적(32~64) 대비 배치 추론 처리량 저하 | A10G / A100 GPU 사용 시 `batch_size=32` 이상으로 처리량 8배 이상 향상 |

---

## 📄 공식 도큐먼트 (Documentation)

자세한 시스템 아키텍처 및 세부 운영 매뉴얼은 `docs/` 내에 체계적으로 명세화되어 있습니다.

### 🌟 튜토리얼 및 아키텍처
* **[통합 요약 명세서 (SUMMARY.md)](docs/SUMMARY.md)**: 전체 시스템 구조 Overview.
* **[로컬 셋업 가이드 (SETUP.md)](docs/SETUP.md)**: 전체 인프라망 수동 디버그 및 셋업 매뉴얼.
* **[코어 백엔드 시스템망 (core_backend_system.md)](docs/architecture/core_backend_system.md)**: API 설계, DB 스키마, Auth 종합 기술.
* **[프론트엔드 UI 아키텍처망 (frontend_ui_system.md)](docs/architecture/frontend_ui_system.md)**: SSR/SPA 하이브리드 구조 및 통합 에셋 관리 규약.
* **[머신러닝 및 검색망 (search_and_ml_system.md)](docs/architecture/search_and_ml_system.md)**: YOLO Crop 및 ES kNN 3단계 전략 맵.
* **[통합 파이프라인망 (data_pipeline_system.md)](docs/architecture/data_pipeline_system.md)**: 에어플로우 기반 9단계 자동화 크롤링 적재.

### 🛠️ 관리자 운영 관제
* **[인프라 모니터링망 (infra_monitoring_system.md)](docs/admin/infra_monitoring_system.md)**: 하드웨어 메트릭 수집 구조.
* **[로그 수집망 (log_monitoring_system.md)](docs/admin/log_monitoring_system.md)**: Filebeat-Kafka 안전 로그망.
* **[알림 봇 시스템 (alert_monitoring_system.md)](docs/admin/alert_monitoring_system.md)**: Slack 에러 알림.

---

## 📚 참고문헌
1. 노준영, 『요즘 소비 트렌드 2026』, 슬로디미디어, 2025
2. DeepFashion2: A Versatile Benchmark for Detection, Pose Estimation, Segmentation and Re-Identification of Clothing Images
3. Fashion-CLIP: Leveraging CLIP for Fashion Image-Text Retrieval
4. YOLOv11: Real-Time Object Detection and Segmentation
5. LLaVA: Visual Instruction Tuning, Liu et al., 2023
6. Sentence-BERT: Sentence Embeddings using Siamese BERT-Networks, Reimers & Gurevych, 2019

---

<div align="center">
  <b>작성자: 한대성</b> | 최종 업데이트: 2026-12-12
</div>