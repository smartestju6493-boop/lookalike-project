"""자라 배치 잡. 공통 로직은 batch_common.py 참고."""
from pyspark.sql.functions import coalesce, col, concat, element_at, lit

from batch_common import BrandSpec, run_brand_job

SPEC = BrandSpec(
    brand_name="zara",
    prefix="ZR",
    app_name="FashionBatchJobZara",
    image_url=lambda: coalesce(col("thumbnailImageUrl"), element_at(col("goodsImages"), 1)),
    # 크롤링 URL에는 세션·필터 파라미터가 붙어 있어 상품번호 기반 공유 URL로 정규화
    origin_url=lambda: concat(lit("https://www.zara.com/kr/ko/share/-p"), col("goodsNo"), lit(".html")),
)

if __name__ == "__main__":
    run_brand_job(SPEC)
