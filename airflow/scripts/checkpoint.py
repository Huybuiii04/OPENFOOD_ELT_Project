import json
import re
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

BUCKET_NAME = "raw-food-project"
KEY = "checkpoint/checkpoint.json"
BATCH_PREFIX = "bronze/product_part_"
DEFAULT_CHECKPOINT = {"last_crawled_page": 0, "next_batch_number": 1}

def next_batch_from_s3(s3):
    """Next free batch number, for checkpoints written before next_batch_number existed."""
    keys = s3.list_keys(bucket_name=BUCKET_NAME, prefix=BATCH_PREFIX) or []
    numbers = [int(m.group(1)) for m in (re.search(r"product_part_(\d+)\.csv$", k) for k in keys) if m]
    return max(numbers, default=0) + 1

def load_checkpoint(aws_conn_id = "aws_default"):
    s3 = S3Hook(aws_conn_id=aws_conn_id)
    
    # Tạo bucket nếu chưa tồn tại
    try:
        s3.create_bucket(bucket_name=BUCKET_NAME, region_name='ap-southeast-1')
    except Exception as e:
        # Bucket đã tồn tại hoặc lỗi khác, không cần handle
        pass
    
    # Nếu checkpoint chưa tồn tại, bắt đầu từ trang 1
    try:
        if not s3.check_for_key(KEY, BUCKET_NAME):
            return DEFAULT_CHECKPOINT.copy()
        
        data = s3.read_key(KEY, BUCKET_NAME)
        checkpoint = json.loads(data)
        if "next_batch_number" not in checkpoint:
            checkpoint["next_batch_number"] = next_batch_from_s3(s3)
        return {
            "last_crawled_page": int(checkpoint.get("last_crawled_page", 0)),
            "next_batch_number": int(checkpoint["next_batch_number"]),
        }
    except Exception as e:
        # If checkpoint cannot be read, fail the task instead of risking duplicate/ skipped uploads.
        raise RuntimeError(f"Checkpoint load error: {str(e)}") from e

def save_checkpoint(last_crawled_page, next_batch_number, aws_conn_id="aws_default"):
    payload = json.dumps({
        "last_crawled_page": last_crawled_page,
        "next_batch_number": next_batch_number,
    })
    
    s3 = S3Hook(aws_conn_id=aws_conn_id)
    
    try:
        s3.load_string(
            string_data=payload,
            key=KEY,
            bucket_name=BUCKET_NAME,
            replace=True
        )
        print(f"Checkpoint saved: page {last_crawled_page}, next batch {next_batch_number}")
    except Exception as e:
        raise RuntimeError(f"Checkpoint save error (page {last_crawled_page}): {str(e)}") from e
