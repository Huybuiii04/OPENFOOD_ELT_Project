import os
import aiohttp
import asyncio
import logging
import io
import csv
import sys

# Fix import path
sys.path.insert(0, os.path.dirname(__file__))

from checkpoint import load_checkpoint, save_checkpoint
from uploadS3 import upload_to_s3


BUCKET_NAME = "raw-food-project"
PREFIX = "bronze/"

BASE_URL = "https://world.openfoodfacts.org/api/v2/search?page={}&page_size=100"
TOTAL_PAGES = 1000
CONCURRENCY = 10  # 10 concurrent - balanced for rate limiting
MAX_ROW_PER_FILE = 10000
# Open Food Facts allows 10 search requests per minute
REQUEST_DELAY = 6.0
USER_AGENT = os.getenv("OFF_USER_AGENT") or "OpenFoodELT/1.0"


write_lock = asyncio.Lock()
SEMAPHORE = asyncio.Semaphore(CONCURRENCY)
next_request_time = 0

async def wait_for_slot():
    """Give every request (retries included) its own start time, REQUEST_DELAY apart."""
    global next_request_time
    now = asyncio.get_running_loop().time()
    # No await between reading and updating the slot, so concurrent tasks cannot share one.
    slot = max(now, next_request_time)
    next_request_time = slot + REQUEST_DELAY
    await asyncio.sleep(slot - now)

async def fetch_page(session, page):
    url = BASE_URL.format(page)
    timeout = aiohttp.ClientTimeout(total=180)  # 180s timeout for heavily throttled responses
    for attempt in range(8):  # 8 attempts for heavy rate limiting
        await wait_for_slot()
        try:
            async with session.get(url, timeout=timeout) as res:
                if res.status == 200:
                    data = await res.json()
                    logging.info(f"Page {page} fetched successfully")
                    return data.get("products", [])
                elif res.status == 429:  # Rate limit
                    logging.warning(f"Page {page} rate limited (429), attempt {attempt+1}/8")
                    if attempt < 7:
                        wait_time = 10 * (2 ** attempt)  
                        logging.info(f"Rate limited - waiting {wait_time}s")
                        await asyncio.sleep(wait_time)
                else: # other res.status
                    logging.warning(f"Page {page} HTTP {res.status}, attempt {attempt+1}/8")
                    if attempt < 7:
                        await asyncio.sleep(5 * (2 ** attempt))
        except (asyncio.TimeoutError, aiohttp.ClientError) as e: # Network errors
            logging.warning(f"Page {page} {type(e).__name__}, attempt {attempt+1}/8")
            if attempt < 7:
                wait_time = 15 * (2 ** attempt)  
                logging.info(f"Waiting {wait_time}s before retry")
                await asyncio.sleep(wait_time)
        except Exception as e:
            logging.warning(f"Page {page} {type(e).__name__}: {str(e)}, attempt {attempt+1}/8")
            if attempt < 7:
                await asyncio.sleep(5 * (2 ** attempt))
    
    # Fail the task so the checkpoint does not move past a page that was never fetched.
    raise RuntimeError(f"Failed to fetch page {page} after 8 attempts")

async def write_rows(rows , writer):
    async with write_lock:
        for row in rows :
            writer.writerow(row)
            

async def process_page(session , page , writer):
    async with SEMAPHORE :
        products = await fetch_page(session , page)
        rows = []
        
        for p in products :
            nutriments = p.get("nutriments") or {}
            rows.append([
                p.get("id" , ""),
                p.get("code" , ""),
                p.get("product_name", ""),
                p.get("brands" , ""),
                p.get("countries" , ""),
                p.get("categories" , ""),
                p.get("ingredients_text" , ""),
                p.get("nutriscore_grade" , ""),
                nutriments.get("energy_100g" , ""),
                nutriments.get("sugars_100g" , ""),
                
            ])
        await write_rows(rows , writer)
        return len(rows)

async def crawl_async():
        checkpoint = load_checkpoint()
        start_page = checkpoint["last_crawled_page"] + 1
        batch_number = checkpoint["next_batch_number"]
        if start_page > TOTAL_PAGES:
            # Previous cycle is complete: crawl again from page 1 to pick up product changes.
            # batch_number keeps increasing, so earlier files are not overwritten.
            start_page = 1
        logging.info(f"Starting from page {start_page}")
        
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        
        writer.writerow([
            "id", "code", "product_name", "brands", "countries",
            "categories", "ingredients_text", "nutriscore_grade",
            "energy_100g", "sugars_100g"
        ])
        
        row_count = 0
        current_page = start_page - 1
        
        async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}) as session:
            tasks = []
            
            for page in range(start_page, TOTAL_PAGES + 1):
                
                tasks.append(process_page(session, page, writer))
                current_page = page
                
                if len(tasks) >= CONCURRENCY:
                    result = await asyncio.gather(*tasks)
                    rows_in_batch = sum(result)
                    row_count += rows_in_batch
                    tasks = []
                    logging.info(f"Processed up to page {page} with {row_count} total rows")
                    
                    # Upload when reaching 10k rows
                    if row_count >= MAX_ROW_PER_FILE:
                        s3_key = f"{PREFIX}product_part_{batch_number}.csv"

                        upload_to_s3(
                            BUCKET_NAME=BUCKET_NAME,
                            KEY=s3_key,
                            string_data=buffer.getvalue()
                        )
                        logging.info(f"Uploaded {s3_key} to S3 with {row_count} rows")
                        save_checkpoint(page, batch_number + 1)
                        
                        # Reset buffer and writer
                        batch_number += 1
                        row_count = 0
                        buffer = io.StringIO()
                        writer = csv.writer(buffer)
                        
                        writer.writerow([
                            "id", "code", "product_name", "brands", "countries",
                            "categories", "ingredients_text", "nutriscore_grade",
                            "energy_100g", "sugars_100g"
                        ])
            
            # Process remaining tasks
            if tasks:
                result = await asyncio.gather(*tasks)
                rows_in_batch = sum(result)
                row_count += rows_in_batch
                logging.info(f"Processed final batch up to page {current_page} with {row_count} total rows")
            
            # Upload remaining data
            if row_count > 0:
                s3_key = f"{PREFIX}product_part_{batch_number}.csv"
                upload_to_s3(
                    BUCKET_NAME=BUCKET_NAME,
                    KEY=s3_key,
                    string_data=buffer.getvalue()
                )
                logging.info(f"Uploaded final batch {s3_key} to S3 with {row_count} rows")
                save_checkpoint(current_page, batch_number + 1)
            elif current_page >= start_page:
                save_checkpoint(current_page, batch_number)


def run_crawl():
    asyncio.run(crawl_async())
