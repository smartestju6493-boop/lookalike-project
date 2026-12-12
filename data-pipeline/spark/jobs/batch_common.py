"""
브랜드 공통 Spark 배치 로직 (HDFS 원본 JSON → PostgreSQL·MongoDB 적재 + 대표 이미지 HDFS 저장).
- 브랜드별 잡 5개에 복제되어 있던 접속 설정·시퀀스 관리·적재·이미지 업로드를 한곳으로 모음.
- 브랜드마다 다른 부분(대표 이미지 필드, 모델 코드, 원본 URL 등)만 `BrandSpec`으로 주입.
- 접속 정보는 전부 환경변수에서 읽음 (코드에 비밀번호 하드코딩 금지).

실행: spark-submit ... fashion_batch_job_<PREFIX>.py <YYYYMMDD>
"""
import datetime
import os
import sys
from dataclasses import dataclass
from typing import Callable, Optional
from urllib.parse import quote_plus

import psycopg2
import requests
from hdfs import InsecureClient
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce, col, concat, current_timestamp, format_string, input_file_name,
    lit, lower, regexp_extract, row_number, to_json,
)
from pyspark.sql.window import Window

# 스파크 워커 내 파이썬 버전 에러 방지
os.environ.setdefault("PYSPARK_PYTHON_VERSION_CHECK", "0")

# spark-submit --packages 와 동일 버전 (python으로 직접 실행할 때도 같은 커넥터 사용)
SPARK_PACKAGES = "org.postgresql:postgresql:42.6.0,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0"
MONGO_COLLECTION = "product_details"  # 백엔드(product.py)가 조회하는 컬렉션명
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
HTTP_TIMEOUT_SEC = 15

# 크롤러가 항상 채우지는 않는 필드: JSON 스키마 추론 시 컬럼 자체가 없으면 참조 오류가 나므로 null로 보정
OPTIONAL_COLUMNS = {
    "url": "string",
    "scraped_url": "string",
    "thumbnailImageUrl": "string",
    "product_code": "string",
    "display_goods_no": "string",
    "goodsImages": "array<string>",
    "goodsMaterial": "map<string,string>",
}


@dataclass(frozen=True)
class BrandSpec:
    """
    브랜드별로 달라지는 추출 규칙.
    - Column 생성에는 활성 SparkContext가 필요하므로 컬럼 표현식은 함수(lambda)로 지연 생성.

    Attributes:
        brand_name (str): HDFS 경로·파일명에 쓰는 소문자 브랜드명 (예: "8seconds").
        prefix (str): product_id 접두사 (예: "8S" → 8S0001).
        app_name (str): Spark 애플리케이션 이름.
        image_url (Callable[[], Column]): 다운로드할 대표 이미지 URL.
        model_code (Callable[[], Column]): 모델(품번) 코드.
        origin_url (Callable[[], Column]): 원본 상품 페이지 URL.
        detail_desc (Callable[[], Column]): MongoDB 상세 설명(JSON 문자열).
    """
    brand_name: str
    prefix: str
    app_name: str
    image_url: Callable[[], Column]
    model_code: Callable[[], Column] = lambda: col("goodsNo")
    origin_url: Callable[[], Column] = lambda: col("url")
    detail_desc: Callable[[], Column] = lambda: to_json(col("goodsMaterial"))


@dataclass(frozen=True)
class Settings:
    """환경변수 기반 접속 설정."""
    pg_host: str
    pg_db: str
    pg_user: str
    pg_pass: str
    mongo_uri: str
    hdfs_base: str
    hdfs_web_url: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:5432/{self.pg_db}"

    @classmethod
    def from_env(cls) -> "Settings":
        mongo_user = os.environ.get("MONGODB_USER", "datauser")
        mongo_pass = os.environ.get("MONGODB_PASSWORD", "")
        default_mongo_uri = (
            f"mongodb://{quote_plus(mongo_user)}:{quote_plus(mongo_pass)}@mongo-main:27017/?authSource=admin"
        )
        return cls(
            pg_host=os.environ.get("POSTGRES_HOST", "postgres-main"),
            pg_db=os.environ.get("POSTGRES_DB", "datadb"),
            pg_user=os.environ.get("POSTGRES_USER", "datauser"),
            pg_pass=os.environ.get("POSTGRES_PASSWORD", ""),
            mongo_uri=os.environ.get("MONGO_URI", default_mongo_uri),
            hdfs_base=os.environ.get("HDFS_BASE", "hdfs://namenode-main:9000"),
            hdfs_web_url=os.environ.get("HDFS_WEB_URL", "http://namenode-main:9870"),
        )


def _pg_connect(cfg: Settings):
    return psycopg2.connect(host=cfg.pg_host, database=cfg.pg_db, user=cfg.pg_user, password=cfg.pg_pass)


def _pg_execute(cfg: Settings, statements: list) -> Optional[tuple]:
    """
    (sql, params) 목록을 한 트랜잭션으로 실행하고 마지막 SELECT 결과 1행 반환.
    - psycopg2의 `with conn`은 커밋만 하고 연결을 닫지 않으므로 직접 close.
    """
    conn = _pg_connect(cfg)
    try:
        cur = conn.cursor()
        row = None
        for sql, params in statements:
            cur.execute(sql, params)
            if sql.lstrip().upper().startswith("SELECT"):
                row = cur.fetchone()
        conn.commit()
        cur.close()
        return row
    finally:
        conn.close()


def get_start_seq(cfg: Settings, brand_key: str) -> int:
    """
    브랜드 시퀀스 다음 번호 조회 (없으면 0으로 등록).
    - 조회 실패 시 1부터 시작하면 기존 product_id와 충돌하므로 예외를 그대로 올려 잡을 실패시킴.

    Args:
        cfg (Settings): 접속 설정.
        brand_key (str): brand_sequences의 키 (대문자 브랜드명).

    Returns:
        int: 이번 배치의 첫 시퀀스 번호.
    """
    row = _pg_execute(cfg, [
        ("""
            CREATE TABLE IF NOT EXISTS brand_sequences (
                brand_name VARCHAR(50) PRIMARY KEY,
                last_seq INTEGER DEFAULT 0
            )
        """, None),
        ("SELECT last_seq FROM brand_sequences WHERE brand_name = %s", (brand_key,)),
    ])
    if row is None:
        print(f"✨ {brand_key} 시퀀스 없음 → 신규 등록")
        _pg_execute(cfg, [("INSERT INTO brand_sequences (brand_name, last_seq) VALUES (%s, 0)", (brand_key,))])
        return 1
    return (row[0] or 0) + 1


def update_last_seq(cfg: Settings, brand_key: str, last_seq: int) -> None:
    """적재 완료 후 마지막 시퀀스 기록. 실패 시 다음 배치의 ID 충돌을 막기 위해 예외를 올림."""
    _pg_execute(cfg, [("UPDATE brand_sequences SET last_seq = %s WHERE brand_name = %s", (last_seq, brand_key))])
    print(f"✅ 시퀀스 업데이트: {brand_key} -> {last_seq}")


def _ensure_columns(df: DataFrame, columns: dict) -> DataFrame:
    for name, dtype in columns.items():
        if name not in df.columns:
            df = df.withColumn(name, lit(None).cast(dtype))
    return df


def build_processed_df(raw_df: DataFrame, spec: BrandSpec, start_seq: int, image_dir: str) -> DataFrame:
    """
    원본 JSON DataFrame에 공통 파생 컬럼 추가.
    - gender·category_code: 크롤러 파일명 규칙 `{brand}_{gender}_{category}_{id}.json`에서 추출.
    - 이미지 파일명도 같은 규칙(`{brand}_{gender}_{category}_{goodsNo}.jpg`)을 써야
      YOLO 단계(yolo_funcs.NAME_RE)가 브랜드·성별·카테고리를 인식함.
    """
    brand = spec.brand_name
    window = Window.partitionBy(lit(brand)).orderBy(col("goodsNo"))
    return (
        _ensure_columns(raw_df, OPTIONAL_COLUMNS)
        .withColumn("idx", row_number().over(window))
        .withColumn("product_id", format_string(f"{spec.prefix}%04d", col("idx").cast("int") + start_seq - 1))
        .withColumn("gender", lower(regexp_extract(col("file_path"), rf"{brand}_([^_]+)_", 1)))
        .withColumn("category_code", lower(regexp_extract(col("file_path"), rf"{brand}_[^_]+_([^_]+)_", 1)))
        .withColumn("image_filename", concat(
            lit(f"{brand}_"), col("gender"), lit("_"), col("category_code"), lit("_"), col("goodsNo"), lit(".jpg")))
        .withColumn("img_hdfs_path", concat(lit(f"{image_dir}/"), col("image_filename")))
        .withColumn("model_code_out", spec.model_code())
        .withColumn("origin_url_out", spec.origin_url())
        .withColumn("image_url_out", spec.image_url())
        .withColumn("base_price_out", coalesce(col("price").cast("int"), lit(0)))
    )


def write_postgres(df: DataFrame, cfg: Settings, brand_key: str) -> None:
    pg_data = df.select(
        col("product_id"),
        col("model_code_out").alias("model_code"),
        lit(brand_key).alias("brand_name"),
        col("goodsNm").alias("prod_name"),
        col("base_price_out").alias("base_price"),
        col("gender"),
        col("category_code"),
        col("img_hdfs_path"),
        col("origin_url_out").alias("origin_url"),
        current_timestamp().alias("create_dt"),
        current_timestamp().alias("update_dt"),
    )
    (pg_data.write.format("jdbc")
        .option("url", cfg.jdbc_url)
        .option("dbtable", "products")
        .option("user", cfg.pg_user)
        .option("password", cfg.pg_pass)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save())
    print("✅ PostgreSQL 적재 완료")


def write_mongo(df: DataFrame, spec: BrandSpec, cfg: Settings, brand_key: str) -> None:
    mongo_data = df.select(
        col("product_id"),
        col("model_code_out").alias("model_code"),
        lit(brand_key).alias("brand_name"),
        col("goodsNm").alias("prod_name"),
        spec.detail_desc().alias("detail_desc"),
        col("base_price_out").alias("base_price"),
        col("img_hdfs_path"),
        col("origin_url_out").alias("origin_url"),
        col("goodsImages").alias("all_images"),
        current_timestamp().alias("create_dt"),
    )
    (mongo_data.write.format("mongodb")
        .option("connection.uri", cfg.mongo_uri)
        .option("database", cfg.pg_db)
        .option("collection", MONGO_COLLECTION)
        .mode("append")
        .save())
    print("✅ MongoDB 적재 완료")


def upload_images(df: DataFrame, cfg: Settings, image_dir: str) -> None:
    """
    대표 이미지를 내려받아 WebHDFS로 저장.
    - 이미지 일부 실패는 전체 배치를 막지 않도록 건별로 기록만 함 (기존 동작 유지).
    """
    try:
        client = InsecureClient(cfg.hdfs_web_url, user="root")
        client.makedirs(image_dir)
        rows = df.select(col("image_url_out").alias("url"), col("image_filename")).collect()
        print(f"📸 이미지 다운로드 및 HDFS 전송 시작 (총 {len(rows)}건)...")
        ok, fail = 0, 0
        for r in rows:
            if not r.url:
                continue
            try:
                content = requests.get(r.url, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT_SEC).content
                client.write(f"{image_dir}/{r.image_filename}", data=content, overwrite=True)
                ok += 1
            except Exception as e:
                print(f"❌ {r.image_filename} 저장 실패: {e}")
                fail += 1
        print(f"✅ 이미지 처리 완료: 성공 {ok} / 실패 {fail}")
    except Exception as e:
        print(f"🚨 하둡 클라이언트 연결 또는 이미지 처리 실패: {e}")


def run_brand_job(spec: BrandSpec, argv: Optional[list] = None) -> None:
    """
    브랜드 배치 1회 실행.

    Args:
        spec (BrandSpec): 브랜드별 추출 규칙.
        argv (Optional[list]): 명령행 인자. argv[1] = 대상 날짜(YYYYMMDD), 없으면 오늘.
    """
    argv = sys.argv if argv is None else argv
    target_date = argv[1] if len(argv) > 1 else datetime.datetime.now().strftime("%Y%m%d")
    cfg = Settings.from_env()
    brand_key = spec.brand_name.upper()
    raw_path = f"/raw/{spec.brand_name}/{target_date}"
    image_dir = f"/raw/{spec.brand_name}/image"

    spark = (SparkSession.builder
             .appName(spec.app_name)
             .config("spark.jars.packages", SPARK_PACKAGES)
             .getOrCreate())
    try:
        start_seq = get_start_seq(cfg, brand_key)
        print(f"🚀 Job Start | Brand: {spec.brand_name} | Seq: {start_seq} | Date: {target_date}")

        raw_df = (spark.read.option("multiLine", "true")
                  .json(f"{cfg.hdfs_base}{raw_path}/*.json")
                  .withColumn("file_path", input_file_name()))
        processed_df = build_processed_df(raw_df, spec, start_seq, image_dir).cache()

        total_count = processed_df.count()
        if total_count == 0:
            print("❌ 수집된 데이터가 없습니다. 잡을 종료합니다.")
            return
        print(f"📊 처리할 데이터: {total_count} 건")

        write_postgres(processed_df, cfg, brand_key)
        write_mongo(processed_df, spec, cfg, brand_key)
        upload_images(processed_df, cfg, image_dir)
        update_last_seq(cfg, brand_key, start_seq + total_count - 1)
        print(f"🏁 {brand_key} 잡 완료! 총 {total_count} 건 처리됨.")
    finally:
        spark.stop()
