"""유니클로 배치 잡. 공통 로직은 batch_common.py 참고."""
from pyspark.sql.functions import coalesce, col, element_at

from batch_common import BrandSpec, run_brand_job

SPEC = BrandSpec(
    brand_name="uniqlo",
    prefix="UQ",
    app_name="FashionBatchJobUniqlo",
    image_url=lambda: element_at(col("goodsImages"), 1),
    # 화면 표시용 품번(display_goods_no)이 있으면 우선 사용 (네이버 최저가 검색 키)
    model_code=lambda: coalesce(col("display_goods_no"), col("goodsNo")),
    origin_url=lambda: coalesce(col("url"), col("scraped_url")),
)

if __name__ == "__main__":
    run_brand_job(SPEC)
