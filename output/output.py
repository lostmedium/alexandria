import hashlib
import html
import json
import logging
import os
import re
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote_plus

import boto3
import coordination
from botocore.config import Config


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
s3 = boto3.client("s3", config=Config(max_pool_connections=16))
sqs = boto3.client("sqs")
PROVENANCE = re.compile(r"> (?:Source|Part|Document|Section): .*|> Chunk \d+ of \d+")
NO_CONTENT = "> **Technical Content:** None in this section."


def manifest_key_for(source_key):
    if not isinstance(source_key, str) or not source_key.lower().endswith(".pdf"):
        raise ValueError(f"Source key must be a PDF: {source_key}")
    filename = source_key.rsplit("/", 1)[-1][:-4]
    return f"{filename}/source-{coordination.source_id(source_key)}__manifest.json"


def read_manifest(key, version):
    body = s3.get_object(
        Bucket=os.environ["REVIEWED_BUCKET"], Key=key, VersionId=version,
    )["Body"]
    try:
        return json.loads(body.read())
    finally:
        body.close()


def ordered_chunks(manifest, key):
    prefix = key[:-len("manifest.json")]
    pattern = re.compile(
        re.escape(f"{prefix}revision-{manifest['revision']}__generation-{manifest['generation']}__")
        + r"part-(\d{6,})-chunk-(\d{6,})-[0-9a-f]{64}\.md"
    )
    chunks = manifest["chunks"]
    if not isinstance(chunks, list) or not chunks:
        raise ValueError(f"Manifest has no chunks: {key}")
    ordered = {}
    for chunk in chunks:
        match = pattern.fullmatch(chunk["key"])
        if (not match or not chunk.get("version_id")
                or not re.fullmatch(r"[0-9a-f]{64}", str(chunk.get("sha256", "")))):
            raise ValueError(f"Invalid reviewed chunk in {key}")
        position = tuple(map(int, match.groups()))
        if position in ordered:
            raise ValueError(f"Duplicate chunk position in {key}: {position}")
        ordered[position] = chunk
    return [ordered[position] for position in sorted(ordered)]


def content(raw):
    text = raw.decode("utf-8")
    lines = text.splitlines(keepends=True)
    index = 0
    while index < len(lines) and PROVENANCE.fullmatch(lines[index].rstrip()):
        index += 1
    if index and index < len(lines) and not lines[index].strip():
        index += 1
    result = "".join(lines[index:])
    cleaned = re.sub(r"\n<<<END>>>[ \t]*\r?\n?$", "\n", result)
    if cleaned != result:
        logger.warning("Removed misplaced review end marker from fragment")
        result = cleaned
    return "" if not result.strip() or result.strip() == NO_CONTENT else result


def review_issues(bucket, chunk):
    if not chunk.get("report_key") or not chunk.get("report_version"):
        raise ValueError(f"Reviewed chunk has no issue report: {chunk['key']}")
    body = s3.get_object(
        Bucket=bucket, Key=chunk["report_key"], VersionId=chunk["report_version"],
    )["Body"]
    try:
        report = json.loads(body.read())
    finally:
        body.close()
    issues = report.get("issues")
    if not isinstance(issues, list) or any(
        not ((isinstance(issue, str) and issue.strip())
             or (isinstance(issue, dict)
                 and isinstance(issue.get("description"), str) and issue["description"].strip()
                 and isinstance(issue.get("quote"), str)))
        for issue in issues
    ):
        raise ValueError(f"Invalid issue report: {chunk['key']}")
    return [
        {"description": issue, "quote": ""} if isinstance(issue, str) else issue
        for issue in issues
    ]


def mark_reviews(text, issues, number):
    if not issues:
        return text, number
    fence = None
    fenced = []
    offset = 0
    for line in text.splitlines(keepends=True):
        marker = re.match(r"^ {0,3}(`{3,}|~{3,})", line)
        if marker:
            if fence is None:
                fence = (marker[1], offset)
            elif marker[1][0] == fence[0][0] and len(marker[1]) >= len(fence[0]):
                fenced.append((fence[1], offset + len(line)))
                fence = None
        offset += len(line)
    if fence:
        fenced.append((fence[1], len(text)))
    spans = {}
    for issue in issues:
        quote = issue["quote"]
        if not quote or text.count(quote) != 1:
            spans = {}
            break
        position = text.index(quote)
        start = text.rfind("\n\n", 0, position) + 2
        if start == 1:
            start = 0
        end = text.find("\n\n", position + len(quote))
        end = len(text) if end < 0 else end
        if (any(start < right and end > left for left, right in fenced)
                or any("|" in line for line in text[start:end].splitlines())):
            spans = {}
            break
        spans.setdefault((start, end), []).append(issue)
    localized = bool(spans)
    if not localized:
        spans = {(0, len(text)): issues}
    ordered = sorted(spans.items())
    if any(ordered[i][0][1] > ordered[i + 1][0][0] for i in range(len(ordered) - 1)):
        ordered = [((0, len(text)), issues)]
        localized = False
    result = []
    cursor = 0
    for (start, end), span_issues in ordered:
        number += 1
        notes = "\n".join(
            f"> {line}" for issue in span_issues for line in issue["description"].splitlines()
        )
        passage = text[start:end].rstrip("\n")
        if localized and all(
            not re.match(r"^(?:\s{4}| {0,3}(?:[#>*+-]|\d+[.)]\s|`{3,}|~{3,}))", line)
            and "<" not in line and ">" not in line
            for line in passage.splitlines() if line.strip()
        ):
            passage = f"<mark>{passage}</mark>"
        result.append(text[cursor:start])
        result.append(f"> [!WARNING]\n> <mark>Review {number} starts</mark>\n{notes}\n")
        for issue in span_issues:
            if issue["quote"]:
                quote = html.escape(" ".join(issue["quote"].split()))
                result.append(f"> <mark>{quote}</mark>\n")
        result.append("\n")
        result.append(passage)
        result.append(f"\n\n> [!WARNING]\n> <mark>Review {number} ends</mark>")
        cursor = end
    result.append(text[cursor:])
    return "".join(result), number


def read_reviewed_chunk(chunk):
    bucket = os.environ["REVIEWED_BUCKET"]
    body = s3.get_object(
        Bucket=bucket, Key=chunk["key"], VersionId=chunk["version_id"],
    )["Body"]
    try:
        raw = body.read()
    finally:
        body.close()
    if hashlib.sha256(raw).hexdigest() != chunk["sha256"]:
        raise ValueError(f"Reviewed chunk does not match manifest hash: {chunk['key']}")
    return content(raw), review_issues(bucket, chunk)


def assemble(key, version=None):
    reviewed_bucket = os.environ["REVIEWED_BUCKET"]
    current = s3.head_object(Bucket=reviewed_bucket, Key=key).get("VersionId")
    if not current:
        raise RuntimeError(f"Reviewed manifest has no version ID: {key}")
    if version and version != current:
        logger.info("Skipping superseded reviewed manifest %s", key)
        return {"status": "superseded"}
    manifest = read_manifest(key, current)
    source_key = manifest["source_key"]
    if manifest_key_for(source_key) != key:
        raise ValueError(f"Manifest does not match source key: {key}")
    with coordination.locked(coordination.source_id(source_key)):
        if s3.head_object(Bucket=reviewed_bucket, Key=key).get("VersionId") != current:
            return {"status": "superseded"}
        analyzed_version = s3.head_object(
            Bucket=os.environ["ANALYZED_BUCKET"], Key=key,
        ).get("VersionId")
        if not analyzed_version:
            raise RuntimeError(f"Analyzed manifest has no version ID: {key}")
        if analyzed_version != manifest["analyzed_manifest_version"]:
            logger.info("Skipping reviewed manifest for superseded analysis %s", key)
            return {"status": "superseded"}
        staging_version = s3.head_object(
            Bucket=os.environ["STAGING_BUCKET"], Key=key,
        ).get("VersionId")
        if not staging_version:
            raise RuntimeError(f"Staging manifest has no version ID: {key}")
        if staging_version != manifest["staging_manifest_version"]:
            logger.info("Skipping reviewed manifest for superseded staging manifest %s", key)
            return {"status": "superseded"}
        chunks = ordered_chunks(manifest, key)
        title = manifest["chapter_title"]
        if not isinstance(title, str) or not title.strip() or "\n" in title or "\r" in title:
            raise ValueError(f"Invalid chapter title in {key}")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "assembled.md"
            with path.open("wb") as target, ThreadPoolExecutor(max_workers=16) as executor:
                target.write(f"## {title}\n".encode("utf-8"))
                written = True
                review_number = 0
                for offset in range(0, len(chunks), 16):
                    for part, issues in executor.map(
                        read_reviewed_chunk, chunks[offset:offset + 16],
                    ):
                        part, review_number = mark_reviews(part, issues, review_number)
                        if part:
                            if written:
                                target.write(b"\n")
                            target.write(part.encode("utf-8"))
                            if not part.endswith("\n"):
                                target.write(b"\n")
                            written = True
            output_key = source_key + ".md"
            s3.upload_file(
                str(path), os.environ["OUTPUT_BUCKET"], output_key,
                ExtraArgs={
                    "ContentType": "text/markdown; charset=utf-8",
                    "Metadata": {"manifest-version": current},
                },
            )
    logger.info("Assembled %d reviewed chunks into %s", len(chunks), output_key)
    return {"status": "assembled", "key": output_key, "chunks": len(chunks)}


def lambda_handler(event, context):
    if "source_key" in event:
        return assemble(manifest_key_for(event["source_key"]))
    failures = []
    for message in event["Records"]:
        try:
            body = json.loads(message["body"])
            if body.get("Event") == "s3:TestEvent":
                continue
            for record in body["Records"]:
                obj = record["s3"]["object"]
                if not obj.get("versionId"):
                    raise ValueError("Reviewed manifest event has no version ID")
                assemble(unquote_plus(obj["key"]), obj["versionId"])
        except coordination.LockBusy as error:
            logger.info("Deferring %s: %s", message["messageId"], error)
            sqs.change_message_visibility(
                QueueUrl=os.environ["QUEUE_URL"],
                ReceiptHandle=message["receiptHandle"], VisibilityTimeout=30,
            )
            failures.append({"itemIdentifier": message["messageId"]})
    return {"batchItemFailures": failures}
