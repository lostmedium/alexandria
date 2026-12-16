import hashlib
import json
import logging
import os
import shutil
import tempfile
from datetime import timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from xml.etree import ElementTree

import boto3
import coordination
import urllib3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError
from urllib3.util import Retry, Timeout


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
http = urllib3.PoolManager(
    retries=Retry(total=3, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504]),
    timeout=Timeout(connect=10, read=60),
)
dynamodb = boto3.resource("dynamodb")
s3 = boto3.client("s3")
lambda_client = boto3.client(
    "lambda", config=Config(read_timeout=900, retries={"total_max_attempts": 1}),
)
WORK_DIR = Path(tempfile.gettempdir()) / "alexandria-download"
MAX_FEED_BYTES = 5 * 1024 * 1024


def get_response(url):
    response = http.request("GET", url, preload_content=False)
    if not 200 <= response.status < 300:
        response.close()
        response.release_conn()
        raise ValueError(f"HTTP {response.status} fetching {url}")
    return response


def newest_rss_date(url):
    response = get_response(url)
    try:
        data = response.read(MAX_FEED_BYTES + 1)
        if len(data) > MAX_FEED_BYTES:
            raise ValueError(f"RSS feed exceeds {MAX_FEED_BYTES} bytes: {url}")
    finally:
        response.close()
        response.release_conn()

    root = ElementTree.fromstring(data)
    dates = []
    for item in root.findall("./channel/item"):
        value = item.findtext("pubDate")
        if not value:
            raise ValueError(f"RSS item has no pubDate: {url}")
        date = parsedate_to_datetime(value.strip())
        if date.tzinfo is None:
            raise ValueError(f"RSS pubDate has no timezone: {value}")
        dates.append((date.astimezone(timezone.utc), value.strip()))
    if not dates:
        raise ValueError(f"RSS feed has no items: {url}")
    return max(dates)[1]


def download_pdf(url, path):
    response = get_response(url)
    try:
        with path.open("wb") as file:
            for chunk in response.stream(64 * 1024):
                file.write(chunk)
        with path.open("rb") as file:
            if b"%PDF-" not in file.read(1024):
                raise ValueError(f"Response is not a PDF: {url}")
    finally:
        response.close()
        response.release_conn()


def stored_pdf_hash(bucket, key, head):
    digest = head.get("Metadata", {}).get("sha256")
    if digest:
        return digest
    body = s3.get_object(
        Bucket=bucket, Key=key, VersionId=head.get("VersionId", "null"),
    )["Body"]
    try:
        digest = hashlib.sha256()
        while data := body.read(1024 * 1024):
            digest.update(data)
        return digest.hexdigest()
    finally:
        body.close()


def process_item(table, bucket, item):
    manual = "rss" not in item
    if manual:
        pending = item.get("download_pending")
        if not isinstance(pending, bool):
            raise ValueError(f"Manual PDF requires boolean download_pending: {item['sk']}")
        if not pending:
            logger.info("No manual download pending for %s", item["sk"])
            return
    else:
        date = newest_rss_date(item["rss"])
        if date == item.get("lastupdate"):
            logger.info("No update for %s", item["sk"])
            return

    key = item["fname"]
    source = coordination.source_id(key)
    with coordination.locked(source):
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
        except ClientError as error:
            if error.response["Error"]["Code"] not in ("404", "NoSuchKey", "NotFound"):
                raise
            head = None
        previous_version = head.get("VersionId", "null") if head else ""
        with tempfile.TemporaryDirectory(dir=WORK_DIR) as directory:
            path = Path(directory) / "download.pdf"
            download_pdf(item["link"], path)
            with path.open("rb") as file:
                digest = hashlib.file_digest(file, "sha256").hexdigest()
            state = coordination.state(source)
            blocked = state and state.get("status") == "blocked" \
                and state.get("version") == previous_version
            if head and not blocked and stored_pdf_hash(bucket, key, head) == digest:
                logger.info("PdfContentUnchanged key=%s sha256=%s", key, digest)
            else:
                coordination.put_state(
                    source, status="blocked", version=previous_version, source_key=key,
                )
                result = lambda_client.invoke(
                    FunctionName=os.environ["CLEANUP_FUNCTION_NAME"],
                    InvocationType="RequestResponse",
                    Payload=json.dumps({"key": key}).encode("utf-8"),
                )
                try:
                    payload = result["Payload"].read()
                finally:
                    result["Payload"].close()
                if result.get("FunctionError"):
                    raise RuntimeError(f"Cleanup failed for {key}: {payload.decode('utf-8')}")
                s3.upload_file(
                    str(path), bucket, key,
                    ExtraArgs={"ContentType": "application/pdf", "Metadata": {"sha256": digest}},
                )
        if manual:
            table.update_item(
                Key={"pk": item["pk"], "sk": item["sk"]},
                UpdateExpression="SET download_pending = :pending",
                ConditionExpression=(
                    "attribute_exists(pk) AND attribute_exists(sk) "
                    "AND attribute_not_exists(rss) AND download_pending = :requested"
                ),
                ExpressionAttributeValues={":pending": False, ":requested": True},
            )
        else:
            table.update_item(
                Key={"pk": item["pk"], "sk": item["sk"]},
                UpdateExpression="SET lastupdate = :date",
                ConditionExpression="attribute_exists(pk) AND attribute_exists(sk)",
                ExpressionAttributeValues={":date": date},
            )
    logger.info("Checked %s", item["sk"])


def lambda_handler(event, context):
    table = dynamodb.Table(os.environ["TABLE_NAME"])
    bucket = os.environ["BUCKET_NAME"]
    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    WORK_DIR.mkdir()
    failures = []
    try:
        query = {"KeyConditionExpression": Key("pk").eq("PDF#") & Key("sk").begins_with("PDF#")}
        while True:
            result = table.query(**query)
            for item in result["Items"]:
                try:
                    process_item(table, bucket, item)
                except Exception:
                    logger.exception("Failed to process %s", item.get("sk", "<unknown>"))
                    failures.append(item.get("sk", "<unknown>"))
            if "LastEvaluatedKey" not in result:
                break
            query["ExclusiveStartKey"] = result["LastEvaluatedKey"]
    finally:
        shutil.rmtree(WORK_DIR)
    if failures:
        raise RuntimeError(f"Failed to process {len(failures)} PDF record(s): {', '.join(failures)}")
    return {"status": "ok"}
