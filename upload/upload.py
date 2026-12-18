import base64
import hashlib
import json
import logging
import os
import re
import time
from urllib.parse import quote, unquote_plus

import boto3
import urllib3
from boto3.dynamodb.conditions import Key
from urllib3.util import Retry, Timeout


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
s3 = boto3.client("s3")
secrets = boto3.client("secretsmanager")
dynamodb = boto3.resource("dynamodb")
http = urllib3.PoolManager(
    retries=Retry(
        total=3, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["GET"]),
    ),
    timeout=Timeout(connect=10, read=60),
)
REPOSITORY = "https://api.github.com/repos/lostmedium/papyrus"


class GitHubError(RuntimeError):
    def __init__(self, method, path, status):
        super().__init__(f"GitHub {method} {path}: HTTP {status}")
        self.status = status


def github_request(method, path, token, *, raw=False, payload=None, missing_ok=False):
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github.raw+json" if raw else "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "alexandria-upload",
    }
    if payload is not None:
        headers["Content-Type"] = "application/json"
    response = http.request(
        method, REPOSITORY + path, headers=headers,
        body=json.dumps(payload).encode("utf-8") if payload is not None else None,
        redirect=False,
    )
    if response.status == 404 and missing_ok:
        return None
    if not 200 <= response.status < 300:
        raise GitHubError(method, path, response.status)
    return response.data if raw else json.loads(response.data)


def update_file(path, content, token, branch):
    endpoint = "/contents/" + quote(path, safe="/")
    existing = github_request(
        "GET", endpoint + "?ref=" + quote(branch, safe=""), token,
        raw=True, missing_ok=True,
    )
    if existing == content:
        logger.info("GitHub file is unchanged: %s", path)
        return False
    payload = {
        "message": f"Update {path}",
        "content": base64.b64encode(content).decode("ascii"),
        "branch": branch,
    }
    if existing is not None:
        payload["sha"] = hashlib.sha1(
            f"blob {len(existing)}\0".encode("ascii") + existing
        ).hexdigest()
    for attempt in range(4):
        try:
            github_request("PUT", endpoint, token, payload=payload)
            break
        except GitHubError as error:
            if error.status not in (500, 502, 503, 504) or attempt == 3:
                raise
            logger.warning("GitHub update failed for %s: HTTP %s; retrying", path, error.status)
            time.sleep(2 ** attempt)
            current = github_request(
                "GET", endpoint + "?ref=" + quote(branch, safe=""), token,
                raw=True, missing_ok=True,
            )
            if current == content:
                logger.info("GitHub file was updated despite the error: %s", path)
                return True
            if current != existing:
                logger.error("GitHub file changed after the failed update: %s", path)
                raise
    logger.info("Updated GitHub file: %s", path)
    return True


def markdown_text(value):
    return re.sub(r"([\\`*_{}\[\]<>()#!|])", r"\\\1", value)


def readme():
    table = dynamodb.Table(os.environ["TABLE_NAME"])
    query = {
        "KeyConditionExpression": Key("pk").eq("PDF#") & Key("sk").begins_with("PDF#"),
        "ProjectionExpression": "#topic, #name, fname",
        "ExpressionAttributeNames": {"#topic": "topic", "#name": "name"},
        "ConsistentRead": True,
    }
    topics = {}
    while True:
        page = table.query(**query)
        for item in page["Items"]:
            for field in ("topic", "name", "fname"):
                value = item.get(field)
                if not isinstance(value, str) or not value.strip() or "\n" in value or "\r" in value:
                    raise ValueError(f"PDF record has invalid {field}: {item!r}")
            topics.setdefault(item["topic"], []).append((item["name"], item["fname"]))
        if "LastEvaluatedKey" not in page:
            break
        query["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    lines = ["# papyrus", ""]
    for topic in sorted(topics, key=lambda value: (value.casefold(), value)):
        lines.extend([f"## {markdown_text(topic)}", ""])
        for name, filename in sorted(
            topics[topic], key=lambda entry: (entry[0].casefold(), entry[0], entry[1]),
        ):
            lines.append(f"- [{markdown_text(name)}](scrolls/{quote(filename + '.md', safe='/')})")
        lines.append("")
    return "\n".join(lines).encode("utf-8")


def lambda_handler(event, _context):
    if event.get("Event") == "s3:TestEvent":
        logger.info("Received S3 test event")
        return []
    records = event["Records"]
    if not records:
        raise ValueError("Upload event has no S3 records")
    token = secrets.get_secret_value(
        SecretId=os.environ["GITHUB_TOKEN_SECRET_ARN"],
    )["SecretString"].strip()
    if not token or token == "<EMPTY>":
        raise ValueError("GitHub token secret is not configured; replace <EMPTY> with your token")
    branch = github_request("GET", "", token)["default_branch"]
    index = readme()
    results = []
    bucket = os.environ["BUCKET_NAME"]
    for record in records:
        obj = record["s3"]["object"]
        key = unquote_plus(obj["key"])
        if record["s3"]["bucket"]["name"] != bucket or not key.endswith(".md"):
            raise ValueError(f"Unexpected upload object: {record['s3']!r}")
        version = obj.get("versionId")
        if not version:
            raise ValueError(f"Output event has no version ID: {key}")
        if s3.head_object(Bucket=bucket, Key=key)["VersionId"] != version:
            logger.info("Skipping superseded output: %s", key)
            results.append({"key": key, "status": "superseded"})
            continue
        body = s3.get_object(Bucket=bucket, Key=key, VersionId=version)["Body"]
        try:
            content = body.read()
        finally:
            body.close()
        changed = update_file("scrolls/" + key, content, token, branch)
        results.append({"key": key, "status": "uploaded" if changed else "unchanged"})
    update_file("README.md", index, token, branch)
    return results
