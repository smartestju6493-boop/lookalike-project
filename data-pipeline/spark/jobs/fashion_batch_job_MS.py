"""무신사 배치 잡. 공통 로직은 batch_common.py 참고."""
from pyspark.sql.functions import coalesce, col

from batch_common import BrandSpec, run_brand_job

SPEC = BrandSpec(
    brand_name="musinsa",
    prefix="MS",
    app_name="FashionBatchJobMusinsa",
    image_url=lambda: col("thumbnailImageUrl"),
    model_code=lambda: coalesce(col("product_code"), col("goodsNo")),
    origin_url=lambda: coalesce(col("url"), col("scraped_url")),
)

if __name__ == "__main__":
    run_brand_job(SPEC)
