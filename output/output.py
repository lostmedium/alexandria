import hashlib
import json
import logging
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import unquote_plus

import boto3
import coordination


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
s3 = boto3.client("s3")
PROVENANCE = re.compile(r"> (?:Source|Part|Document|Section): .*|> Chunk \d+ of \d+")
NO_CONTENT = "> **Technical Content:** None in this section."


def manifest_key_for(source_key):
    if not isinstance(source_key, str) or not source_key.lower().endswith(".pdf"):
        raise ValueError(f"Source key must be a PDF: {source_key}")
    filename = source_key.rsplit("/", 1)[-1][:-4]
    return f"{filename}/source-{coordination.source_id(source_key)}__manifest.json"


def read_manifest(key, version):
    body = s3.get_object(
        Bucket=os.environ["ANALYZED_BUCKET"], Key=key, VersionId=version,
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
            raise ValueError(f"Invalid analyzed chunk in {key}")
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
    return "" if result.strip() == NO_CONTENT else result


def assemble(key, version=None):
    analyzed_bucket = os.environ["ANALYZED_BUCKET"]
    current = s3.head_object(Bucket=analyzed_bucket, Key=key).get("VersionId")
    if not current:
        raise RuntimeError(f"Analyzed manifest has no version ID: {key}")
    if version and version != current:
        logger.info("Skipping superseded analyzed manifest %s", key)
        return {"status": "superseded"}
    manifest = read_manifest(key, current)
    source_key = manifest["source_key"]
    if manifest_key_for(source_key) != key:
        raise ValueError(f"Manifest does not match source key: {key}")
    with coordination.locked(coordination.source_id(source_key)):
        if s3.head_object(Bucket=analyzed_bucket, Key=key).get("VersionId") != current:
            return {"status": "superseded"}
        staging_version = s3.head_object(
            Bucket=os.environ["STAGING_BUCKET"], Key=key,
        ).get("VersionId")
        if not staging_version:
            raise RuntimeError(f"Staging manifest has no version ID: {key}")
        if staging_version != manifest["staging_manifest_version"]:
            logger.info("Skipping analyzed manifest for superseded staging manifest %s", key)
            return {"status": "superseded"}
        chunks = ordered_chunks(manifest, key)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "assembled.md"
            with path.open("wb") as target:
                written = False
                for chunk in chunks:
                    body = s3.get_object(
                        Bucket=analyzed_bucket, Key=chunk["key"], VersionId=chunk["version_id"],
                    )["Body"]
                    try:
                        raw = body.read()
                    finally:
                        body.close()
                    if hashlib.sha256(raw).hexdigest() != chunk["sha256"]:
                        raise ValueError(f"Analyzed chunk does not match manifest hash: {chunk['key']}")
                    part = content(raw)
                    if part:
                        if written:
                            target.write(b"\n")
                        target.write(part.encode("utf-8"))
                        written = True
            output_key = source_key + ".md"
            s3.upload_file(
                str(path), os.environ["OUTPUT_BUCKET"], output_key,
                ExtraArgs={
                    "ContentType": "text/markdown; charset=utf-8",
                    "Metadata": {"manifest-version": current},
                },
            )
    logger.info("Assembled %d analyzed chunks into %s", len(chunks), output_key)
    return {"status": "assembled", "key": output_key, "chunks": len(chunks)}


def lambda_handler(event, context):
    if "source_key" in event:
        return assemble(manifest_key_for(event["source_key"]))
    results = []
    for message in event["Records"]:
        body = json.loads(message["body"])
        if body.get("Event") == "s3:TestEvent":
            continue
        for record in body["Records"]:
            obj = record["s3"]["object"]
            if not obj.get("versionId"):
                raise ValueError("Analyzed manifest event has no version ID")
            results.append(assemble(unquote_plus(obj["key"]), obj["versionId"]))
    return results
