"""탑텐 배치 잡. 공통 로직은 batch_common.py 참고."""
from pyspark.sql.functions import col, element_at

from batch_common import BrandSpec, run_brand_job

SPEC = BrandSpec(
    brand_name="topten",
    prefix="TT",
    app_name="FashionBatchJobTopTen",
    image_url=lambda: element_at(col("goodsImages"), 1),
)

if __name__ == "__main__":
    run_brand_job(SPEC)
