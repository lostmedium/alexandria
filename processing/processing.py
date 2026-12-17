import base64
import hashlib
import json
import logging
import os
import re
import resource
import shutil
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import wraps
from importlib.metadata import version as package_version
from pathlib import Path
from threading import Event
from urllib.parse import unquote_plus

import boto3
import coordination
import pymupdf
import pymupdf4llm
from botocore.config import Config
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
s3 = boto3.client("s3", config=Config(max_pool_connections=20))
sqs = boto3.client("sqs")
lambda_client = boto3.client(
    "lambda", config=Config(read_timeout=900, retries={"total_max_attempts": 1}),
)
PAGE_LIMIT = 25
SPLIT_TIME_BUFFER_MS = 120000
CHUNK_LIMIT = 15000
CONVERSION_OPTIONS = {
    "show_progress": False, "table_strategy": "lines", "ignore_images": True,
}
CONVERTER_VERSIONS = {
    name: package_version(name) for name in ("pymupdf", "pymupdf4llm")
}
WORK_DIR = Path(tempfile.gettempdir()) / "alexandria-processing"
pymupdf4llm.use_layout(False)

# Lambda runtime resets can retain files from a timed-out invocation.
if WORK_DIR.exists():
    shutil.rmtree(WORK_DIR)


@contextmanager
def workdir():
    WORK_DIR.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=WORK_DIR) as directory:
        yield Path(directory)


@contextmanager
def resource_usage(stage, context):
    started = time.monotonic()
    stopped = Event()
    temporary_root = tempfile.gettempdir()

    def sample():
        peak = shutil.disk_usage(temporary_root).used
        while not stopped.wait(1):
            peak = max(peak, shutil.disk_usage(temporary_root).used)
        return max(peak, shutil.disk_usage(temporary_root).used)

    with ThreadPoolExecutor(max_workers=1) as executor:
        measurement = executor.submit(sample)
        try:
            yield
        finally:
            stopped.set()
            peak_tmp = measurement.result()
            logger.info(
                "ProcessingUsage stage=%s request_id=%s duration_ms=%.1f "
                "memory_limit_mb=%s process_peak_memory_mb=%.1f "
                "tmp_peak_used_mb=%.1f tmp_sample_interval_ms=1000",
                stage, getattr(context, "aws_request_id", "unknown"),
                (time.monotonic() - started) * 1000,
                getattr(context, "memory_limit_in_mb", "unknown"),
                resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
                peak_tmp / (1024 * 1024),
            )


class ProcessingPending(RuntimeError):
    pass


def queue_handler(handler):
    @wraps(handler)
    def handle(event, context):
        with resource_usage(handler.__name__.removesuffix("_handler"), context):
            failures = []
            for message in event["Records"]:
                try:
                    handler({"Records": [message]}, context)
                except (coordination.LockBusy, ProcessingPending) as error:
                    logger.info("Deferring %s: %s", message["messageId"], error)
                    sqs.change_message_visibility(
                        QueueUrl=os.environ["QUEUE_URL"],
                        ReceiptHandle=message["receiptHandle"], VisibilityTimeout=30,
                    )
                    failures.append({"itemIdentifier": message["messageId"]})
            return {"batchItemFailures": failures}
    return handle


def events(event):
    for message in event["Records"]:
        body = json.loads(message["body"])
        if body.get("Event") == "s3:TestEvent":
            continue
        for record in body["Records"]:
            yield record["s3"]["bucket"]["name"], unquote_plus(
                record["s3"]["object"]["key"]
            ), record["s3"]["object"]


def download(bucket, key, path, *, etag=None, version=None):
    args = {"Bucket": bucket, "Key": key}
    if etag:
        args["IfMatch"] = etag
    if version:
        args["VersionId"] = version
    response = s3.get_object(**args)
    try:
        with open(path, "wb") as target:
            shutil.copyfileobj(response["Body"], target, length=1024 * 1024)
    finally:
        response["Body"].close()
    return response.get("Metadata", {})


def current_version(bucket, key):
    return s3.head_object(Bucket=bucket, Key=key).get("VersionId", "null")


def cleanup(key):
    result = lambda_client.invoke(
        FunctionName=os.environ["CLEANUP_FUNCTION_NAME"], InvocationType="RequestResponse",
        Payload=json.dumps({"key": key}).encode("utf-8"),
    )
    try:
        payload = result["Payload"].read()
    finally:
        result["Payload"].close()
    if result.get("FunctionError"):
        raise RuntimeError(f"Cleanup failed for {key}: {payload.decode('utf-8')}")


@queue_handler
def split_handler(event, context):
    destination = os.environ["DESTINATION_BUCKET"]
    for bucket, key, obj in events(event):
        if not key.lower().endswith(".pdf"):
            continue
        etag = obj.get("eTag")
        if not etag:
            raise ValueError(f"Missing ETag for {key}")
        version = obj.get("versionId") or "null"
        filename = key.rsplit("/", 1)[-1][:-4]
        source_id = coordination.source_id(key)
        with coordination.locked(f"{source_id}:split", wait_seconds=0):
            with coordination.locked(source_id):
                if current_version(bucket, key) != version:
                    logger.info("Skipping stale PDF event for %s", key)
                    continue
                state = coordination.state(source_id)
                if state and state.get("status") == "blocked" and state.get("version") == version:
                    logger.info("Skipping blocked PDF version for %s", key)
                    continue
                if state and state.get("status") == "ready" and state.get("version") == version:
                    publish_completion(source_id, state)
                    logger.info("Already split %s", key)
                    continue
                if state and state.get("status") == "splitting" and \
                        state.get("version") == version and "next_part" in state:
                    generation = state["generation"]
                else:
                    generation = coordination.generation_id(f"{version}:{uuid.uuid4()}")
                    coordination.put_state(
                        source_id, status="preparing", source_key=key,
                        version=version, generation=generation,
                    )
                    coordination.clear_parts(source_id)
                    cleanup(key)
            metadata = {
                "source-key": base64.b64encode(key.encode()).decode(),
                "source-version": base64.b64encode(version.encode()).decode(),
                "generation": generation,
            }
            with workdir() as directory:
                source = directory / "source.pdf"
                download(bucket, key, source, etag=etag, version=version)
                with source.open("rb") as file:
                    revision_id = hashlib.file_digest(file, "sha256").hexdigest()
                with pymupdf.open(source) as document:
                    if document.page_count == 0:
                        raise ValueError(f"PDF has no pages: {key}")
                    expected = (document.page_count + PAGE_LIMIT - 1) // PAGE_LIMIT
                    with coordination.locked(source_id):
                        state = coordination.state(source_id)
                        if not state or state.get("generation") != generation or \
                                current_version(bucket, key) != version:
                            logger.info("Discarding superseded split %s", key)
                            continue
                        if state["status"] == "preparing":
                            state = {
                                "status": "splitting", "source_key": key, "version": version,
                                "generation": generation, "revision": revision_id,
                                "expected": expected, "next_part": 1,
                            }
                            coordination.put_state(source_id, **state)
                        elif state["revision"] != revision_id or state["expected"] != expected:
                            raise ValueError(f"Split checkpoint does not match PDF: {key}")
                        next_part = int(state["next_part"])
                        if not 1 <= next_part <= expected + 1:
                            raise ValueError(f"Invalid split checkpoint for {key}: {next_part}")
                    removed_images = set()
                    processed_resources = set()
                    replacement = None
                    for index in range(next_part, expected + 1):
                        if context is not None and \
                                context.get_remaining_time_in_millis() <= SPLIT_TIME_BUFFER_MS:
                            sqs.send_message(
                                QueueUrl=os.environ["QUEUE_URL"],
                                MessageBody=event["Records"][0]["body"],
                            )
                            logger.info("Continuing split %s from part %d", key, index)
                            return
                        start = (index - 1) * PAGE_LIMIT
                        part_key = (
                            f"{filename}/source-{source_id}__revision-{revision_id}"
                            f"__generation-{generation}__part-{index:06d}.pdf"
                        )
                        part_path = directory / "part.pdf"
                        exists = False
                        if index == next_part:
                            try:
                                existing = s3.head_object(Bucket=destination, Key=part_key)
                            except ClientError as error:
                                if error.response["Error"]["Code"] not in (
                                    "404", "NoSuchKey", "NotFound",
                                ):
                                    raise
                            else:
                                if any(existing.get("Metadata", {}).get(k) != v
                                       for k, v in metadata.items()):
                                    raise ValueError(f"Split part metadata mismatch: {part_key}")
                                exists = True
                        if not exists:
                            end = min(start + PAGE_LIMIT, document.page_count)
                            for page_number in range(start, end):
                                page = document[page_number]
                                resource_type, resource = document.xref_get_key(
                                    page.xref, "Resources",
                                )
                                if resource_type == "xref" and resource in processed_resources:
                                    continue
                                image_xrefs = {
                                    image[0] for image in page.get_images(full=True)
                                } - removed_images
                                if image_xrefs and replacement is None:
                                    page = document[0]
                                    placeholder = pymupdf.Pixmap(
                                        pymupdf.csGRAY, (0, 0, 1, 1), 1,
                                    )
                                    placeholder.clear_with()
                                    replacement = page.insert_image(page.rect, pixmap=placeholder)
                                    document.update_stream(page.get_contents()[-1], b" ")
                                    removed_images.add(replacement)
                                for xref in image_xrefs:
                                    document.xref_copy(replacement, xref)
                                removed_images.update(image_xrefs)
                                if resource_type == "xref":
                                    processed_resources.add(resource)
                            with pymupdf.open() as part:
                                part.insert_pdf(
                                    document, from_page=start, to_page=end - 1,
                                )
                                part.save(part_path, garbage=4, deflate=True, no_new_id=True)
                        with coordination.locked(source_id):
                            state = coordination.state(source_id)
                            if not state or state.get("generation") != generation or \
                                    current_version(bucket, key) != version:
                                logger.info("Discarding superseded split %s", key)
                                break
                            if not exists:
                                s3.upload_file(
                                    str(part_path), destination, part_key,
                                    ExtraArgs={
                                        "ContentType": "application/pdf", "Metadata": metadata,
                                    },
                                )
                            coordination.put_state(source_id, **{**state, "next_part": index + 1})
                        if not exists:
                            part_path.unlink()
                    else:
                        with coordination.locked(source_id):
                            state = coordination.state(source_id)
                            if not state or state.get("generation") != generation or \
                                    current_version(bucket, key) != version:
                                logger.info("Discarding superseded split %s", key)
                                continue
                            coordination.put_state(
                                source_id, status="ready", source_key=key, version=version,
                                generation=generation, revision=revision_id, expected=expected,
                            )
                            publish_completion(source_id, {
                                **state, "status": "ready",
                            })
                        logger.info("Split %s into revision %s", key, revision_id)


def source_for_part(key):
    match = re.match(
        r"^source-([0-9a-f]{64})__revision-[0-9a-f]{64}"
        r"__generation-([0-9a-f]{64})__part-(\d{6,})",
        key.rsplit("/", 1)[-1],
    )
    if not match:
        return None
    return match.groups()


def valid_part(bucket, key, obj, source, generation):
    state = coordination.state(source)
    if state and state.get("status") == "preparing" and state.get("generation") == generation:
        raise ProcessingPending(f"PDF split is not ready: {source}")
    if not state or state.get("status") not in ("splitting", "ready") or \
            state.get("generation") != generation:
        return False
    if current_version(os.environ["SOURCE_BUCKET"], state["source_key"]) != state["version"]:
        return False
    try:
        version = current_version(bucket, key)
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    return version == (obj.get("versionId") or "null")


def publish_completion(source, state):
    # Call under the source lease, including when the last chunk precedes split completion.
    generation = state["generation"]
    if state["status"] == "ready" and \
            coordination.completed_parts(source, generation) == state["expected"]:
        s3.put_object(
            Bucket=os.environ["CHUNKS_BUCKET"],
            Key=f"__completion__/{source}/{generation}.json",
            Body=json.dumps({
                "source_key": state["source_key"], "source_id": source,
                "generation": generation, "version": state["version"],
                "revision": state["revision"],
            }).encode("utf-8"),
            ContentType="application/json",
        )


def already_converted(destination, key, version):
    try:
        head = s3.head_object(Bucket=destination, Key=key[:-4] + ".md")
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    return head.get("Metadata", {}).get("part-version") == version


def conversion_cache_key(source):
    with source.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    identity = {
        "version": 1, "source_sha256": digest, "libraries": CONVERTER_VERSIONS,
        "use_layout": False, "options": CONVERSION_OPTIONS,
    }
    return hashlib.sha256(
        json.dumps(identity, sort_keys=True).encode("utf-8"),
    ).hexdigest() + ".md"


def read_conversion_cache(key):
    try:
        response = s3.get_object(Bucket=os.environ["CONVERSION_CACHE_BUCKET"], Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    try:
        raw = response["Body"].read()
    finally:
        response["Body"].close()
    if hashlib.sha256(raw).hexdigest() != response.get("Metadata", {}).get("sha256"):
        logger.warning("ConversionCacheInvalid key=%s reason=hash_mismatch", key)
        return None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        logger.warning("ConversionCacheInvalid key=%s reason=invalid_utf8", key)
        return None
    if not text.strip():
        logger.warning("ConversionCacheInvalid key=%s reason=empty_markdown", key)
        return None
    return text


@queue_handler
def convert_handler(event, context):
    destination = os.environ["DESTINATION_BUCKET"]
    for bucket, key, obj in events(event):
        if not key.lower().endswith(".pdf"):
            continue
        identity = source_for_part(key)
        if not identity:
            logger.info("Skipping legacy part event %s", key)
            continue
        source_id, generation, part = identity
        logger.info("Converting %s", key)
        with coordination.locked(
            f"{source_id}:convert:{generation}:{part}", wait_seconds=0,
        ):
            if not valid_part(bucket, key, obj, source_id, generation):
                logger.info("Skipping stale part event %s", key)
                continue
            version = obj.get("versionId") or "null"
            if already_converted(destination, key, version):
                logger.info("Already converted %s", key)
                continue
            with workdir() as directory:
                source = directory / "part.pdf"
                started = time.monotonic()
                logger.info("Downloading PDF part %s", key)
                metadata = download(bucket, key, source, version=obj.get("versionId"))
                logger.info("Downloaded PDF part %s in %.1f seconds", key, time.monotonic() - started)
                cache_key = conversion_cache_key(source)
                cached = read_conversion_cache(cache_key)
                if cached is not None:
                    logger.info("ConversionCacheHit source_id=%s key=%s", source_id, cache_key)
                    text = cached
                else:
                    logger.info("ConversionCacheMiss source_id=%s key=%s", source_id, cache_key)
                    started = time.monotonic()
                    logger.info("Opening PDF part %s", key)
                    with pymupdf.open(source) as document:
                        logger.info("Opened PDF part %s in %.1f seconds", key, time.monotonic() - started)
                        started = time.monotonic()
                        logger.info("Extracting Markdown from %s", key)
                        text = document.to_markdown(**CONVERSION_OPTIONS)
                        logger.info(
                            "Extracted Markdown from %s in %.1f seconds",
                            key, time.monotonic() - started,
                        )
                if not text.strip():
                    raise ValueError(f"No Markdown extracted from {key}")
            with coordination.locked(source_id, wait_seconds=2):
                if not valid_part(bucket, key, obj, source_id, generation):
                    logger.info("Discarding superseded conversion %s", key)
                    continue
                raw = text.encode("utf-8")
                if cached is None:
                    s3.put_object(
                        Bucket=os.environ["CONVERSION_CACHE_BUCKET"], Key=cache_key,
                        Body=raw, ContentType="text/markdown; charset=utf-8",
                        Metadata={"sha256": hashlib.sha256(raw).hexdigest()},
                    )
                s3.put_object(
                    Bucket=destination, Key=key[:-4] + ".md", Body=raw,
                    ContentType="text/markdown; charset=utf-8",
                    Metadata={**metadata, "part-version": version},
                )
        logger.info("Converted %s", key)


def _blocks(text, pattern):
    blocks, current = [], []
    fence = None
    for line in text.splitlines(keepends=True):
        match = re.match(r"^\s*(`{3,}|~{3,})", line)
        if match:
            marker = match.group(1)
            if fence is None:
                fence = marker
            elif marker[0] == fence[0] and len(marker) >= len(fence):
                fence = None
        if fence is None and re.match(pattern, line) and current:
            blocks.append("".join(current))
            current = []
        current.append(line)
    if current:
        blocks.append("".join(current))
    return blocks


def _atoms(text):
    atoms, current = [], []
    fence = None
    table = False
    for line in text.splitlines(keepends=True):
        marker = re.match(r"^\s*(`{3,}|~{3,})", line)
        is_table = line.lstrip().startswith("|")
        if fence:
            current.append(line)
            if marker and marker.group(1)[0] == fence[0] and len(marker.group(1)) >= len(fence):
                atoms.append("".join(current))
                current, fence = [], None
        elif marker:
            if current:
                atoms.append("".join(current))
            current, fence, table = [line], marker.group(1), False
        elif is_table:
            if current and not table:
                atoms.append("".join(current))
                current = []
            current.append(line)
            table = True
        else:
            if current:
                atoms.append("".join(current))
            current, table = [line], False
    if current:
        atoms.append("".join(current))
    return atoms


def _pack(pieces):
    result, current = [], ""
    for piece in pieces:
        if current and len(current) + len(piece) > CHUNK_LIMIT:
            result.append(current)
            current = ""
        current += piece
    if current:
        result.append(current)
    return result


def _paragraphs(text):
    paragraphs, current = [], []
    for atom in _atoms(text):
        current.append(atom)
        if not atom.strip():
            paragraphs.append("".join(current))
            current = []
    if current:
        paragraphs.append("".join(current))
    return paragraphs


def _fit(text, level=0):
    if len(text) <= CHUNK_LIMIT:
        return [text]
    splitters = (
        lambda value: _blocks(value, r"^#{3,6}\s"),
        _paragraphs,
        _atoms,
        lambda value: [value[i:i + CHUNK_LIMIT] for i in range(0, len(value), CHUNK_LIMIT)],
    )
    if level == len(splitters):
        raise ValueError("Unable to split Markdown")
    pieces = splitters[level](text)
    return [
        chunk
        for piece in _pack(pieces)
        for chunk in _fit(piece, level + 1)
    ]


def split_markdown(text):
    result = []
    for section in _pack(_blocks(text, r"^#{1,2}\s")):
        heading = section.splitlines()[0] if re.match(r"^#{1,2}\s", section) else ""
        for index, chunk in enumerate(_fit(section)):
            if index and heading:
                chunk = f"{heading} (continued)\n\n{chunk}"
            if chunk.strip():
                result.append(chunk)
    return result


@queue_handler
def chunk_handler(event, context):
    destination = os.environ["DESTINATION_BUCKET"]
    for bucket, key, obj in events(event):
        if not key.lower().endswith(".md"):
            continue
        identity = source_for_part(key)
        if not identity:
            logger.info("Skipping legacy Markdown event %s", key)
            continue
        source_id, generation, part = identity
        if not valid_part(bucket, key, obj, source_id, generation):
            logger.info("Skipping stale Markdown event %s", key)
            continue
        with workdir() as directory:
            source = directory / "source.md"
            metadata = download(bucket, key, source, version=obj.get("versionId"))
            text = source.read_text(encoding="utf-8")
        chunks = split_markdown(text)
        if not chunks:
            raise ValueError(f"No chunks produced from {key}")
        source_key = base64.b64decode(metadata["source-key"], validate=True).decode("utf-8")
        title = next((line[2:].strip() for line in text.splitlines() if line.startswith("# ")), "")
        new_keys = set()
        uploads = []
        prefix = f"{key[:-3]}-chunk-"
        for number, chunk in enumerate(chunks, 1):
            heading = next(
                (line.lstrip("#").strip().removesuffix(" (continued)")
                 for line in chunk.splitlines() if re.match(r"^#{1,2}\s", line)), ""
            )
            preamble = [f"> Source: {source_key}", f"> Part: {part}"]
            if title:
                preamble.append(f"> Document: {title}")
            if heading and heading != title:
                preamble.append(f"> Section: {heading}")
            preamble.append(f"> Chunk {number} of {len(chunks)}")
            body = "\n".join(preamble) + "\n\n" + chunk
            encoded = body.encode("utf-8")
            digest = hashlib.sha256(encoded).hexdigest()
            chunk_key = f"{prefix}{number:06d}-{digest}.md"
            new_keys.add(chunk_key)
            uploads.append((chunk_key, encoded, digest))

        def upload(item):
            chunk_key, encoded, digest = item
            return s3.put_object(
                Bucket=destination, Key=chunk_key, Body=encoded,
                ContentType="text/markdown; charset=utf-8", Metadata={"sha256": digest},
            )

        with coordination.locked(source_id, wait_seconds=2):
            if not valid_part(bucket, key, obj, source_id, generation):
                logger.info("Discarding superseded chunks %s", key)
                continue
            state = coordination.state(source_id)
            if not 1 <= int(part) <= state["expected"]:
                raise ValueError(f"Unexpected part number in {key}")
            coordination.clear_part(source_id, generation, part)
            existing = {
                item["Key"]
                for page in s3.get_paginator("list_objects_v2").paginate(
                    Bucket=destination, Prefix=prefix,
                )
                for item in page.get("Contents", [])
            }
            with ThreadPoolExecutor(max_workers=16) as executor:
                for _ in executor.map(upload, (item for item in uploads if item[0] not in existing)):
                    pass
            obsolete = [{"Key": old_key} for old_key in existing - new_keys]
            for start in range(0, len(obsolete), 1000):
                result = s3.delete_objects(
                    Bucket=destination,
                    Delete={"Objects": obsolete[start:start + 1000], "Quiet": True},
                )
                if result.get("Errors"):
                    raise RuntimeError(f"Failed to delete old chunks: {result['Errors']}")
            coordination.mark_part(source_id, generation, part, len(new_keys))
            publish_completion(source_id, state)
        logger.info("Chunked %s into %d chunks", key, len(chunks))
