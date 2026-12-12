"""8seconds 배치 잡. 공통 로직은 batch_common.py 참고."""
import json

from pyspark.sql.functions import coalesce, col, element_at, to_json, udf
from pyspark.sql.types import StringType

from batch_common import BrandSpec, run_brand_job

# 상세 정보 중 상품 설명과 무관한 고지 항목(배송·반품 등)은 VLM/검색 텍스트에서 노이즈가 되므로 제거
EXCLUDE_KEYWORDS = ["유의사항", "분쟁해결", "책임자", "환불", "반품", "교환", "배송", "접수방법", "라벨", "SSF SHOP", "매장픽업"]


def filter_material_info(material_json_str):
    if not material_json_str:
        return "{}"
    try:
        data = json.loads(material_json_str)
        filtered = {k: v for k, v in data.items() if not any(word in k for word in EXCLUDE_KEYWORDS)}
        return json.dumps(filtered, ensure_ascii=False)
    except Exception:
        return "{}"


filter_udf = udf(filter_material_info, StringType())

SPEC = BrandSpec(
    brand_name="8seconds",
    prefix="8S",
    app_name="FashionBatchJob8S",
    # 1·2번째 이미지는 배너/로고인 경우가 많아 3번째(없으면 5번째)를 대표 이미지로 사용
    image_url=lambda: coalesce(element_at(col("goodsImages"), 3), element_at(col("goodsImages"), 5)),
    detail_desc=lambda: filter_udf(to_json(col("goodsMaterial"))),
)

if __name__ == "__main__":
    run_brand_job(SPEC)
