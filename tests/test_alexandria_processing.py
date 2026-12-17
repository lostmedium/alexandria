import hashlib
import importlib.util
import json
import os
import re
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import quote_plus

import boto3
import pymupdf
from aws_cdk import App
from aws_cdk.assertions import Match, Template
from botocore.exceptions import ClientError

from test_alexandria_support import FakeCoordination, FakeS3
from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_download import AlexandriaDownloadStack
from alexandria.alexandria_processing import AlexandriaProcessingStack


spec = importlib.util.spec_from_file_location(
    "processing", Path(__file__).parents[1] / "processing/processing.py"
)
processing = importlib.util.module_from_spec(spec)
with patch.object(boto3, "client"):
    spec.loader.exec_module(processing)

stage_spec = importlib.util.spec_from_file_location(
    "staging_integration", Path(__file__).parents[1] / "staging/staging.py"
)
staging = importlib.util.module_from_spec(stage_spec)
with patch.object(boto3, "client"):
    stage_spec.loader.exec_module(staging)


def event(bucket, key, **obj):
    return {"Records": [{"messageId": "message", "receiptHandle": "receipt",
                        "body": json.dumps({"Records": [{
        "s3": {"bucket": {"name": bucket}, "object": {"key": quote_plus(key), **obj}}
    }]})}]}


class ProcessingTest(unittest.TestCase):
    def test_queue_handler_logs_resources_and_preserves_deferred_messages(self):
        context = Mock(aws_request_id="request-2", memory_limit_in_mb=4096)
        handler = Mock(side_effect=processing.ProcessingPending("not ready"))
        handler.__name__ = "chunk_handler"
        message = {"messageId": "pending", "receiptHandle": "receipt"}
        with patch.object(processing, "sqs") as sqs, \
             self.assertLogs(processing.logger, "INFO") as logs:
            result = processing.queue_handler(handler)({"Records": [message]}, context)
        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "pending"}]})
        handler.assert_called_once_with({"Records": [message]}, context)
        sqs.change_message_visibility.assert_called_once_with(
            QueueUrl="queue-url", ReceiptHandle="receipt", VisibilityTimeout=30,
        )
        self.assertIn("ProcessingUsage stage=chunk request_id=request-2", "\n".join(logs.output))

    def test_resource_usage_samples_temporary_storage_and_logs_on_failure(self):
        context = Mock(aws_request_id="request-1", memory_limit_in_mb=4096)
        stopped = Mock()
        stopped.wait.side_effect = [False, True]
        with patch.object(processing, "Event", return_value=stopped), \
             patch.object(processing.shutil, "disk_usage", side_effect=[
                 Mock(used=1024 ** 2), Mock(used=8 * 1024 ** 2), Mock(used=2 * 1024 ** 2),
             ]), \
             patch.object(processing.resource, "getrusage", return_value=Mock(ru_maxrss=2048)), \
             self.assertLogs(processing.logger, "INFO") as logs:
            with self.assertRaisesRegex(RuntimeError, "processing failed"):
                with processing.resource_usage("convert", context):
                    raise RuntimeError("processing failed")
        logged = "\n".join(logs.output)
        self.assertIn("ProcessingUsage stage=convert request_id=request-1", logged)
        self.assertIn("memory_limit_mb=4096 process_peak_memory_mb=2.0", logged)
        self.assertIn("tmp_peak_used_mb=8.0", logged)
        stopped.set.assert_called_once()

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.s3 = FakeS3()
        self.coordination = FakeCoordination()
        for attribute, value in (
            ("WORK_DIR", Path(temporary.name) / "work"),
            ("s3", self.s3), ("coordination", self.coordination), ("cleanup", self.cleanup),
        ):
            change = patch.object(processing, attribute, value)
            change.start()
            self.addCleanup(change.stop)
        env = patch.dict(os.environ, {
            "SOURCE_BUCKET": "downloads", "QUEUE_URL": "queue-url", "CHUNKS_BUCKET": "chunks",
            "CONVERSION_CACHE_BUCKET": "conversion-cache",
        })
        env.start()
        self.addCleanup(env.stop)

    def cleanup(self, key):
        prefix = (
            f"{key.rsplit('/', 1)[-1][:-4]}/"
            f"source-{self.coordination.source_id(key)}__"
        )
        marker = f"__completion__/{self.coordination.source_id(key)}/"
        for bucket, name in list(self.s3.objects):
            if bucket in ("parts", "markdown", "chunks") and (
                name.startswith(prefix) or (bucket == "chunks" and name.startswith(marker))
            ):
                del self.s3.objects[(bucket, name)]

    def put_pdf(self, key, data):
        self.s3.put_object("downloads", key, data, "application/pdf")
        return self.object_event("downloads", key)

    def object_event(self, bucket, key):
        item = self.s3.objects[(bucket, key)]
        return event(bucket, key, eTag=item["etag"], versionId=item["version"])

    def run_split(self, source_event):
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            processing.split_handler(source_event, None)

    def run_convert(self, key, text):
        with patch.object(processing.pymupdf.Document, "to_markdown", return_value=text), \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(self.object_event("parts", key), None)

    def run_chunk(self, key):
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "chunks"}):
            processing.chunk_handler(self.object_event("markdown", key), None)

    def test_completion_requires_all_parts_and_reprocessing_removes_old_chunks(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            data = pdf.tobytes()
        key = "guides/My guide.pdf"
        source_event = self.put_pdf(key, data)
        with patch.object(processing, "PAGE_LIMIT", 1):
            self.run_split(source_event)
        parts = sorted(name for bucket, name in self.s3.objects if bucket == "parts")
        self.assertEqual(len(parts), 2)
        self.assertTrue(all(re.fullmatch(
            r"My guide/source-[0-9a-f]{64}__revision-[0-9a-f]{64}"
            r"__generation-[0-9a-f]{64}__part-\d{6}\.pdf", part,
        ) for part in parts))
        for part in parts:
            self.run_convert(part, "# Title\n\nold\n")
        markdown = [part[:-4] + ".md" for part in parts]
        self.run_chunk(markdown[0])
        self.assertFalse(any(name.startswith("__completion__/") for _, name in self.s3.objects))
        self.run_chunk(markdown[1])
        markers = [name for bucket, name in self.s3.objects
                   if bucket == "chunks" and name.startswith("__completion__/")]
        self.assertEqual(len(markers), 1)
        before = self.s3.objects[("chunks", markers[0])]["version"]

        original_part = self.s3.objects[("parts", parts[0])]
        self.s3.put_object(
            "parts", parts[0], original_part["body"] + b"\n",
            "application/pdf", original_part["metadata"],
        )
        self.run_convert(parts[0], "# Title\n\nnew\n")
        self.run_chunk(markdown[0])
        chunk_keys = [name for bucket, name in self.s3.objects
                      if bucket == "chunks" and name.startswith(markdown[0][:-3] + "-chunk-")]
        self.assertEqual(len(chunk_keys), 1)
        chunk = self.s3.objects[("chunks", chunk_keys[0])]
        self.assertIn(b"new", chunk["body"])
        self.assertEqual(chunk["metadata"]["sha256"], hashlib.sha256(chunk["body"]).hexdigest())
        self.assertNotEqual(before, self.s3.objects[("chunks", markers[0])]["version"])

    def test_old_events_cannot_recreate_outputs_after_update(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        key = "guide.pdf"
        old_source = self.put_pdf(key, data)
        self.run_split(old_source)
        old_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        old_part_event = self.object_event("parts", old_part)
        self.run_convert(old_part, "# Old\n")
        old_markdown = old_part[:-4] + ".md"
        old_markdown_event = self.object_event("markdown", old_markdown)
        self.run_chunk(old_markdown)
        old_generation = self.coordination.state(self.coordination.source_id(key))["generation"]
        self.assertEqual(self.coordination.completed_parts(
            self.coordination.source_id(key), old_generation), 1)
        new_source = self.put_pdf(key, data + b"\n")
        self.run_split(new_source)
        self.assertEqual(self.coordination.completed_parts(
            self.coordination.source_id(key), old_generation), 0)
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            processing.split_handler(old_source, None)
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(old_part_event, None)
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "chunks"}):
            processing.chunk_handler(old_markdown_event, None)
        self.assertNotIn(("parts", old_part), self.s3.objects)
        self.assertNotIn(("markdown", old_markdown), self.s3.objects)
        self.assertFalse(any(bucket == "chunks" for bucket, _ in self.s3.objects))

    def test_duplicate_pdf_event_does_not_remove_existing_parts(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        self.run_split(source_event)
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        version = self.s3.objects[("parts", part)]["version"]
        self.run_split(source_event)
        self.assertEqual(self.s3.objects[("parts", part)]["version"], version)

    def test_parts_convert_and_chunk_before_split_finishes(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        unlink = Path.unlink
        processed = []
        source = self.coordination.source_id("guide.pdf")

        def process_part(path, *args, **kwargs):
            if path.name == "part.pdf":
                parts = sorted(name for bucket, name in self.s3.objects if bucket == "parts")
                part = parts[-1]
                state = self.coordination.state(source)
                self.assertEqual(state["status"], "splitting")
                self.assertEqual(state["expected"], 2)
                self.assertEqual(len(parts), len(processed) + 1)
                self.run_convert(part, "# Overlap\n")
                self.run_chunk(part[:-4] + ".md")
                processed.append(part)
                self.assertEqual(
                    self.coordination.completed_parts(source, state["generation"]), len(processed),
                )
                self.assertFalse(any(name.startswith("__completion__/")
                                     for _, name in self.s3.objects))
                with patch.object(processing, "sqs") as sqs:
                    result = processing.split_handler(source_event, None)
                self.assertEqual(result, {
                    "batchItemFailures": [{"itemIdentifier": "message"}],
                })
                sqs.change_message_visibility.assert_called_once()
            return unlink(path, *args, **kwargs)

        with patch.object(processing, "PAGE_LIMIT", 1), \
             patch.object(Path, "unlink", process_part):
            self.run_split(source_event)
        self.assertEqual(len(processed), 2)
        self.assertEqual(self.coordination.state(source)["status"], "ready")
        markers = [name for bucket, name in self.s3.objects
                   if bucket == "chunks" and name.startswith("__completion__/")]
        self.assertEqual(len(markers), 1)
        with patch.object(staging, "s3", self.s3), \
             patch.object(staging, "coordination", self.coordination), \
             patch.dict(os.environ, {"STAGING_BUCKET": "staging"}):
            staging.lambda_handler(self.object_event("chunks", markers[0]), None)
        manifest = json.loads(self.s3.objects[
            ("staging", f"guide/source-{source}__manifest.json")
        ]["body"])
        self.assertEqual(len(manifest["chunks"]), 2)

    def test_split_waits_for_chunk_publication_without_restarting(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        source = self.coordination.source_id("guide.pdf")
        original_locked = self.coordination.locked
        acquisitions = 0
        started = threading.Event()
        holder = None

        def hold_source():
            with original_locked(source):
                started.set()
                time.sleep(2.5)

        @contextmanager
        def contend(key, *, wait_seconds=30):
            nonlocal acquisitions, holder
            if key == source:
                acquisitions += 1
                if acquisitions == 3:
                    holder = threading.Thread(target=hold_source)
                    holder.start()
                    if not started.wait(5):
                        raise TimeoutError("test lock holder did not start")
            with original_locked(key, wait_seconds=wait_seconds):
                yield

        try:
            with patch.object(self.coordination, "locked", side_effect=contend), \
                 patch.object(processing, "sqs") as sqs, \
                 patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
                result = processing.split_handler(source_event, None)
            self.assertEqual(result, {"batchItemFailures": []})
            sqs.change_message_visibility.assert_not_called()
            self.assertEqual(self.coordination.state(source)["status"], "ready")
            self.assertEqual(sum(bucket == "parts" for bucket, _ in self.s3.objects), 1)
        finally:
            if holder is not None:
                holder.join(5)

    def test_failed_split_retry_preserves_completed_parts_and_chunks(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        upload = self.s3.upload_file

        def fail_second(path, bucket, key, ExtraArgs):
            if key.endswith("000002.pdf"):
                raise RuntimeError("split interrupted")
            return upload(path, bucket, key, ExtraArgs)

        with patch.object(processing, "PAGE_LIMIT", 1), \
             patch.object(self.s3, "upload_file", side_effect=fail_second):
            with self.assertRaisesRegex(RuntimeError, "split interrupted"):
                self.run_split(source_event)
        old_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(old_part, "# Partial\n")
        self.run_chunk(old_part[:-4] + ".md")
        self.assertFalse(any(name.startswith("__completion__/") for _, name in self.s3.objects))
        old_event = self.object_event("parts", old_part)
        source = self.coordination.source_id("guide.pdf")
        old_generation = self.coordination.state(source)["generation"]
        item = self.s3.objects[("parts", old_part)]
        with patch.object(processing, "PAGE_LIMIT", 1):
            self.run_split(source_event)
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(old_event, None)
        self.assertEqual(self.coordination.state(source)["generation"], old_generation)
        self.assertEqual(self.coordination.completed_parts(source, old_generation), 1)
        self.assertEqual(self.s3.objects[("parts", old_part)]["version"], item["version"])
        self.assertTrue(any(bucket == "chunks" for bucket, _ in self.s3.objects))
        self.assertEqual(self.coordination.state(source)["status"], "ready")

    def test_split_continues_before_timeout_without_repeating_completed_part(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        context = Mock()
        context.get_remaining_time_in_millis.side_effect = [500000, 100000]
        with patch.object(processing, "PAGE_LIMIT", 1), \
             patch.object(processing, "sqs") as sqs, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            result = processing.split_handler(source_event, context)
            self.assertEqual(result, {"batchItemFailures": []})
            sqs.send_message.assert_called_once_with(
                QueueUrl="queue-url", MessageBody=source_event["Records"][0]["body"],
            )
            source = self.coordination.source_id("guide.pdf")
            state = self.coordination.state(source)
            self.assertEqual(state["next_part"], 2)
            part = next(name for bucket, name in self.s3.objects if bucket == "parts")
            version = self.s3.objects[("parts", part)]["version"]
            processing.split_handler(source_event, None)
        self.assertEqual(self.coordination.state(source)["generation"], state["generation"])
        self.assertEqual(self.coordination.state(source)["status"], "ready")
        self.assertEqual(self.s3.objects[("parts", part)]["version"], version)
        self.assertEqual(sum(bucket == "parts" for bucket, _ in self.s3.objects), 2)

    def test_split_recovers_part_uploaded_before_checkpoint_failure(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        put_state = self.coordination.put_state

        def fail_checkpoint(source, **values):
            if values.get("next_part") == 2:
                raise RuntimeError("checkpoint failed")
            put_state(source, **values)

        with patch.object(self.coordination, "put_state", side_effect=fail_checkpoint):
            with self.assertRaisesRegex(RuntimeError, "checkpoint failed"):
                self.run_split(source_event)
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        version = self.s3.objects[("parts", part)]["version"]
        self.run_split(source_event)
        self.assertEqual(self.s3.objects[("parts", part)]["version"], version)
        self.assertEqual(self.coordination.state(self.coordination.source_id("guide.pdf"))[
            "status"], "ready")

    def test_split_continuation_does_not_resume_a_replaced_version(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            data = pdf.tobytes()
        old_event = self.put_pdf("guide.pdf", data)
        context = Mock()
        context.get_remaining_time_in_millis.side_effect = [500000, 100000]
        with patch.object(processing, "PAGE_LIMIT", 1), \
             patch.object(processing, "sqs"), \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            processing.split_handler(old_event, context)
            source = self.coordination.source_id("guide.pdf")
            old_generation = self.coordination.state(source)["generation"]
            new_event = self.put_pdf("guide.pdf", data + b"\n")
            processing.split_handler(old_event, None)
            self.assertEqual(self.coordination.state(source)["generation"], old_generation)
            processing.split_handler(new_event, None)
        self.assertNotEqual(self.coordination.state(source)["generation"], old_generation)
        self.assertEqual(self.coordination.state(source)["status"], "ready")
        self.assertTrue(all(old_generation not in name for bucket, name in self.s3.objects
                            if bucket == "parts"))

    def test_split_continuation_send_failure_is_not_acknowledged(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        context = Mock()
        context.get_remaining_time_in_millis.return_value = 100000
        with patch.object(processing, "sqs") as sqs, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            sqs.send_message.side_effect = RuntimeError("queue unavailable")
            with self.assertRaisesRegex(RuntimeError, "queue unavailable"):
                processing.split_handler(source_event, context)
        self.run_split(source_event)
        self.assertEqual(self.coordination.state(self.coordination.source_id("guide.pdf"))[
            "status"], "ready")

    def test_replacement_between_part_uploads_cannot_finish_old_split(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            data = pdf.tobytes()
        old_event = self.put_pdf("guide.pdf", data)
        unlink = Path.unlink

        def replace(path, *args, **kwargs):
            if path.name == "part.pdf":
                self.put_pdf("guide.pdf", data + b"\n")
            return unlink(path, *args, **kwargs)

        with patch.object(processing, "PAGE_LIMIT", 1), patch.object(Path, "unlink", replace):
            self.run_split(old_event)
        source = self.coordination.source_id("guide.pdf")
        self.assertEqual(self.coordination.state(source)["status"], "splitting")
        self.assertEqual(sum(bucket == "parts" for bucket, _ in self.s3.objects), 1)
        self.assertFalse(any(name.startswith("__completion__/") for _, name in self.s3.objects))

    def test_split_retry_publishes_completion_after_marker_upload_failure(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        unlink = Path.unlink
        put_object = self.s3.put_object

        def finish_part(path, *args, **kwargs):
            if path.name == "part.pdf":
                part = next(name for bucket, name in self.s3.objects if bucket == "parts")
                self.run_convert(part, "# Complete\n")
                self.run_chunk(part[:-4] + ".md")
            return unlink(path, *args, **kwargs)

        def fail_marker(*args, **kwargs):
            if kwargs.get("Key", "").startswith("__completion__/"):
                raise RuntimeError("marker upload failed")
            return put_object(*args, **kwargs)

        with patch.object(Path, "unlink", finish_part), \
             patch.object(self.s3, "put_object", side_effect=fail_marker):
            with self.assertRaisesRegex(RuntimeError, "marker upload failed"):
                self.run_split(source_event)
        source = self.coordination.source_id("guide.pdf")
        generation = self.coordination.state(source)["generation"]
        with patch.object(self.s3, "upload_file") as upload:
            self.run_split(source_event)
        upload.assert_not_called()
        self.assertIn(("chunks", f"__completion__/{source}/{generation}.json"), self.s3.objects)

    def test_identical_pdf_bytes_in_new_version_start_new_generation(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        self.run_split(self.put_pdf("guide.pdf", data))
        old_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_split(self.put_pdf("guide.pdf", data))
        new_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.assertNotEqual(old_part, new_part)
        self.assertIn(f"__revision-{hashlib.sha256(data).hexdigest()}__", new_part)
        self.assertNotIn(("parts", old_part), self.s3.objects)

    def test_new_split_does_not_wait_for_old_conversion_or_publish_stale_markdown(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        source_event = self.put_pdf("guide.pdf", data)
        self.run_split(source_event)
        old_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        part_event = self.object_event("parts", old_part)
        entered, release, split_finished = threading.Event(), threading.Event(), threading.Event()
        errors = []

        def convert():
            try:
                processing.convert_handler(part_event, None)
            except Exception as error:
                errors.append(error)

        def split(new_event):
            try:
                processing.split_handler(new_event, None)
            except Exception as error:
                errors.append(error)
            finally:
                split_finished.set()

        def extract(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release conversion")
            return "# Old\n"

        with patch.object(processing.pymupdf.Document, "to_markdown", side_effect=extract), \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            old_worker = threading.Thread(target=convert)
            old_worker.start()
            self.assertTrue(entered.wait(5))
            new_event = self.put_pdf("guide.pdf", data + b"\n")
            os.environ["DESTINATION_BUCKET"] = "parts"
            new_worker = threading.Thread(target=split, args=(new_event,))
            new_worker.start()
            try:
                self.assertTrue(split_finished.wait(5))
            finally:
                release.set()
                old_worker.join(5)
                new_worker.join(5)
            self.assertTrue(split_finished.is_set())
        self.assertEqual(errors, [])
        self.assertNotIn(("markdown", old_part[:-4] + ".md"), self.s3.objects)
        self.assertNotIn(("parts", old_part), self.s3.objects)

    def test_different_parts_convert_in_parallel(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            pdf.new_page()
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        with patch.object(processing, "PAGE_LIMIT", 1):
            self.run_split(source_event)
        parts = sorted(name for bucket, name in self.s3.objects if bucket == "parts")
        barrier = threading.Barrier(2, timeout=5)
        errors = []

        def extract(*args, **kwargs):
            barrier.wait()
            return "# Parallel\n"

        def convert(key):
            try:
                processing.convert_handler(self.object_event("parts", key), None)
            except Exception as error:
                errors.append(error)

        with patch.object(processing.pymupdf.Document, "to_markdown", side_effect=extract), \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            workers = [threading.Thread(target=convert, args=(key,)) for key in parts]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(10)
        self.assertEqual(errors, [])
        self.assertTrue(all(("markdown", key[:-4] + ".md") in self.s3.objects for key in parts))

    def test_duplicate_conversion_skips_extraction_and_preserves_markdown_version(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Once\n")
        before = self.s3.objects[("markdown", part[:-4] + ".md")]["version"]
        with patch.object(processing.pymupdf.Document, "to_markdown") as extract, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            result = processing.convert_handler(self.object_event("parts", part), None)
        extract.assert_not_called()
        self.assertEqual(result, {"batchItemFailures": []})
        self.assertEqual(self.s3.objects[("markdown", part[:-4] + ".md")]["version"], before)

    def test_update_reuses_unchanged_part_with_current_provenance(self):
        with pymupdf.open() as pdf:
            pdf.new_page().insert_text((72, 72), "Unchanged first page")
            pdf.new_page().insert_text((72, 72), "Second page")
            original = pdf.tobytes()
            pdf[1].insert_text((72, 100), "New material")
            updated = pdf.tobytes()
        with patch.object(processing, "PAGE_LIMIT", 1):
            self.run_split(self.put_pdf("guide.pdf", original))
            old_parts = sorted(key for bucket, key in self.s3.objects if bucket == "parts")
            original_bytes = self.s3.objects[("parts", old_parts[0])]["body"]
            self.run_convert(old_parts[0], "# First\n")
            self.run_convert(old_parts[1], "# Second\n")
            self.run_split(self.put_pdf("guide.pdf", updated))
        parts = sorted(key for bucket, key in self.s3.objects if bucket == "parts")
        self.assertEqual(self.s3.objects[("parts", parts[0])]["body"], original_bytes)
        with patch.object(processing.pymupdf.Document, "to_markdown", return_value="# Updated\n") as extract, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}), \
             self.assertLogs(processing.logger, "INFO") as logs:
            for part in parts:
                processing.convert_handler(self.object_event("parts", part), None)
        extract.assert_called_once()
        self.assertIn("ConversionCacheHit", "\n".join(logs.output))
        markdown = self.s3.objects[("markdown", parts[0][:-4] + ".md")]
        current = self.s3.objects[("parts", parts[0])]
        self.assertEqual(markdown["body"], b"# First\n")
        self.assertEqual(markdown["metadata"], {
            **current["metadata"], "part-version": current["version"],
        })
        for part in parts:
            self.run_chunk(part[:-4] + ".md")
        source = self.coordination.source_id("guide.pdf")
        generation = self.coordination.state(source)["generation"]
        self.assertEqual(self.coordination.completed_parts(source, generation), 2)
        chunk_key, chunk = next((key, item) for (bucket, key), item in self.s3.objects.items()
                                if bucket == "chunks" and "-chunk-" in key
                                and "__part-000001-" in key)
        self.assertTrue(chunk_key.startswith(parts[0][:-4] + "-chunk-"))
        self.assertIn(b"> Source: guide.pdf\n> Part: 000001\n", chunk["body"])

    def test_conversion_cache_invalidates_for_options_or_library_versions(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Original\n")
        for attribute, value in (
            ("CONVERSION_OPTIONS", {**processing.CONVERSION_OPTIONS, "table_strategy": "text"}),
            ("CONVERTER_VERSIONS", {**processing.CONVERTER_VERSIONS, "pymupdf": "new-version"}),
        ):
            with self.subTest(attribute=attribute):
                item = self.s3.objects[("parts", part)]
                self.s3.put_object("parts", part, item["body"], "application/pdf", item["metadata"])
                with patch.object(processing, attribute, value), \
                     patch.object(processing.pymupdf.Document, "to_markdown",
                                  return_value="# Changed\n") as extract, \
                     patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
                    processing.convert_handler(self.object_event("parts", part), None)
                extract.assert_called_once()
                self.assertEqual(self.s3.objects[("markdown", part[:-4] + ".md")]["body"],
                                 b"# Changed\n")

    def test_invalid_conversion_cache_is_logged_and_regenerated(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Original\n")
        cache_key = next(key for bucket, key in self.s3.objects if bucket == "conversion-cache")
        for raw, digest in (
            (b"corrupt", "0" * 64),
            (b"\xff", hashlib.sha256(b"\xff").hexdigest()),
            (b"\n", hashlib.sha256(b"\n").hexdigest()),
        ):
            with self.subTest(raw=raw):
                self.s3.put_object("conversion-cache", cache_key, raw, "text/markdown",
                                   {"sha256": digest})
                item = self.s3.objects[("parts", part)]
                self.s3.put_object("parts", part, item["body"], "application/pdf", item["metadata"])
                with self.assertLogs(processing.logger, "WARNING") as logs:
                    self.run_convert(part, "# Regenerated\n")
                self.assertIn("ConversionCacheInvalid", "\n".join(logs.output))
                self.assertEqual(self.s3.objects[("markdown", part[:-4] + ".md")]["body"],
                                 b"# Regenerated\n")

    def test_empty_conversion_is_not_cached_or_published(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        with self.assertRaisesRegex(ValueError, "No Markdown extracted"):
            self.run_convert(part, "")
        self.assertFalse(any(bucket in ("conversion-cache", "markdown")
                             for bucket, _ in self.s3.objects))

    def test_conversion_cache_access_errors_do_not_publish_markdown(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        for operation in ("get_object", "put_object"):
            with self.subTest(operation=operation):
                original = getattr(self.s3, operation)

                def denied(**args):
                    if args["Bucket"] == "conversion-cache":
                        raise ClientError(
                            {"Error": {"Code": "AccessDenied", "Message": "cache denied"}},
                            operation,
                        )
                    return original(**args)

                with patch.object(self.s3, operation, side_effect=denied):
                    with self.assertRaises(ClientError):
                        self.run_convert(part, "# Valid\n")
                self.assertNotIn(("markdown", part[:-4] + ".md"), self.s3.objects)

    def test_superseded_cache_hit_does_not_publish_old_generation(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        self.run_split(self.put_pdf("guide.pdf", data))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Cached\n")
        item = self.s3.objects[("parts", part)]
        self.s3.put_object("parts", part, item["body"], "application/pdf", item["metadata"])
        read = processing.read_conversion_cache

        def replace(cache_key):
            cached = read(cache_key)
            self.run_split(self.put_pdf("guide.pdf", data + b"\n"))
            return cached

        with patch.object(processing, "read_conversion_cache", side_effect=replace), \
             patch.object(processing.pymupdf.Document, "to_markdown") as extract, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(self.object_event("parts", part), None)
        extract.assert_not_called()
        self.assertNotIn(("markdown", part[:-4] + ".md"), self.s3.objects)

    def test_busy_duplicate_and_not_ready_parts_retry_after_thirty_seconds(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        source, generation, number = processing.source_for_part(part)
        state = self.coordination.state(source)
        sqs = Mock()
        with patch.object(processing, "sqs", sqs), \
             patch.object(processing.pymupdf.Document, "to_markdown") as extract, \
             patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            with self.coordination.locked(f"{source}:convert:{generation}:{number}"):
                result = processing.convert_handler(self.object_event("parts", part), None)
            self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "message"}]})
            state["status"] = "preparing"
            result = processing.convert_handler(self.object_event("parts", part), None)
            self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "message"}]})
        extract.assert_not_called()
        self.assertEqual(sqs.change_message_visibility.call_count, 2)
        sqs.change_message_visibility.assert_called_with(
            QueueUrl="queue-url", ReceiptHandle="receipt", VisibilityTimeout=30,
        )
        self.assertFalse(any(bucket == "markdown" for bucket, _ in self.s3.objects))

    def test_real_native_conversion_of_smaller_parts_preserves_text_and_headings(self):
        with pymupdf.open() as pdf:
            for number in range(51):
                page = pdf.new_page()
                page.insert_text((72, 72), "Native guide", fontsize=20)
                page.insert_text((72, 110), f"Searchable page {number + 1}", fontsize=10)
                if number == 0:
                    for x in (72, 172, 272):
                        page.draw_line((x, 150), (x, 210))
                    for y in (150, 180, 210):
                        page.draw_line((72, y), (272, y))
                    for x, y, value in (
                        (82, 170, "Field"), (182, 170, "Value"),
                        (82, 200, "Key"), (182, 200, "Example"),
                    ):
                        page.insert_text((x, y), value, fontsize=10)
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        parts = sorted(name for bucket, name in self.s3.objects if bucket == "parts")
        self.assertEqual(len(parts), 3)
        for key, expected_pages in zip(parts, (25, 25, 1)):
            with pymupdf.open(stream=self.s3.objects[("parts", key)]["body"]) as pdf:
                self.assertEqual(pdf.page_count, expected_pages)
            with patch.object(
                processing.pymupdf4llm, "_layout_to_markdown",
                side_effect=AssertionError("ML layout must not run"),
            ), patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
                processing.convert_handler(self.object_event("parts", key), None)
            self.run_chunk(key[:-4] + ".md")
        text = "".join(
            self.s3.objects[("markdown", key[:-4] + ".md")]["body"].decode() for key in parts
        )
        self.assertIn("# Native guide", text)
        self.assertRegex(text, r"\|\s*Field\s*\|\s*Value\s*\|")
        self.assertRegex(text, r"\|\s*Key\s*\|\s*Example\s*\|")
        self.assertTrue(all(f"Searchable page {number + 1}" in text for number in range(51)))
        source = self.coordination.source_id("guide.pdf")
        generation = self.coordination.state(source)["generation"]
        self.assertEqual(self.coordination.completed_parts(source, generation), 3)

    def test_native_conversion_does_not_decode_images_for_layout(self):
        with pymupdf.open() as pdf:
            page = pdf.new_page()
            page.insert_text((72, 72), "Searchable guide", fontsize=20)
            pixmap = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 10, 10))
            pixmap.clear_with(255)
            page.insert_image(pymupdf.Rect(72, 100, 172, 200), pixmap=pixmap)
            original = pdf.tobytes()
        with pymupdf.open(stream=original) as source:
            expected = processing.pymupdf.Document.to_markdown(
                source, show_progress=False, table_strategy="lines", ignore_images=True,
            )
        self.run_split(self.put_pdf("guide.pdf", original))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        with pymupdf.open(stream=self.s3.objects[("parts", part)]["body"]) as stripped:
            image_xrefs = {
                image[0] for page in stripped for image in page.get_images(full=True)
            }
            self.assertTrue(image_xrefs)
            self.assertTrue(all(
                stripped.extract_image(xref)["width"] == 1
                and stripped.extract_image(xref)["height"] == 1
                for xref in image_xrefs
            ))
        with patch.object(
            pymupdf.Page, "get_image_rects",
            side_effect=AssertionError("Image decoding must not run"),
        ), patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(self.object_event("parts", part), None)
        text = self.s3.objects[("markdown", part[:-4] + ".md")]["body"].decode()
        self.assertIn("Searchable guide", text)
        self.assertEqual(text, expected)
        self.run_chunk(part[:-4] + ".md")
        chunk_key = next(
            key for bucket, key in self.s3.objects
            if bucket == "chunks" and "-chunk-" in key
        )
        chunk = self.s3.objects[("chunks", chunk_key)]["body"].decode()
        self.assertIn("> Part: 000001\n", chunk)
        self.assertNotIn(f"> Part: {part}\n", chunk)

    def test_split_removes_shared_image_from_every_part_without_changing_text(self):
        with pymupdf.open() as pdf:
            pixmap = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 10, 10))
            pixmap.clear_with(255)
            first = pdf.new_page()
            first.insert_text((72, 72), "First page")
            image = first.insert_image(pymupdf.Rect(72, 100, 172, 200), pixmap=pixmap)
            second = pdf.new_page()
            second.insert_text((72, 72), "Second page")
            second.insert_image(pymupdf.Rect(72, 100, 172, 200), xref=image)
            resource_type, resource = pdf.xref_get_key(pdf[0].xref, "Resources")
            self.assertEqual(resource_type, "xref")
            pdf.xref_set_key(second.xref, "Resources", resource)
            source_event = self.put_pdf("guide.pdf", pdf.tobytes())
        get_images = pymupdf.Page.get_images
        image_lookups = []

        def track_images(page, *args, **kwargs):
            image_lookups.append(page.number)
            return get_images(page, *args, **kwargs)

        with patch.object(processing, "PAGE_LIMIT", 1), \
             patch.object(pymupdf.Page, "get_images", track_images):
            self.run_split(source_event)
        self.assertEqual(image_lookups, [0])
        parts = sorted(name for bucket, name in self.s3.objects if bucket == "parts")
        for key, text in zip(parts, ("First page", "Second page"), strict=True):
            with pymupdf.open(stream=self.s3.objects[("parts", key)]["body"]) as part:
                self.assertIn(text, part[0].get_text())
                for image in part[0].get_images(full=True):
                    self.assertEqual(part.extract_image(image[0])["width"], 1)

    def test_native_conversion_keeps_text_inside_shaded_boxes(self):
        with pymupdf.open() as pdf:
            page = pdf.new_page()
            page.insert_text((72, 72), "Example policy:", fontsize=11)
            page.draw_rect(pymupdf.Rect(72, 100, 576, 500), fill=(0.98, 0.98, 0.98), color=None)
            for start, end in (
                ((71.25, 103.75), (576.75, 103.75)),
                ((572.25, 99.25), (572.25, 500)),
                ((75.75, 99.25), (75.75, 500)),
            ):
                page.draw_line(start, end, color=(0.84, 0.84, 0.84), width=1.5)
            page.insert_text((85, 130), '{ "Statement": "example" }', fontname="cour")
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(key for bucket, key in self.s3.objects if bucket == "parts")
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "markdown"}):
            processing.convert_handler(self.object_event("parts", part), None)
        text = self.s3.objects[("markdown", part[:-4] + ".md")]["body"].decode()
        self.assertIn('{ "Statement": "example" }', text)

    def test_failed_parallel_upload_does_not_mark_part_complete(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Guide\n\n" + "x" * 40000)
        with patch.object(self.s3, "put_object", side_effect=RuntimeError("upload failed")):
            with self.assertRaisesRegex(RuntimeError, "upload failed"):
                self.run_chunk(part[:-4] + ".md")
        source = self.coordination.source_id("guide.pdf")
        generation = self.coordination.state(source)["generation"]
        self.assertEqual(self.coordination.completed_parts(source, generation), 0)

    def test_duplicate_chunk_event_does_not_reupload_unchanged_chunks(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            self.run_split(self.put_pdf("guide.pdf", pdf.tobytes()))
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Guide\n")
        markdown = part[:-4] + ".md"
        self.run_chunk(markdown)
        chunk = next(key for bucket, key in self.s3.objects
                     if bucket == "chunks" and "-chunk-" in key)
        version = self.s3.objects[("chunks", chunk)]["version"]
        self.run_chunk(markdown)
        self.assertEqual(self.s3.objects[("chunks", chunk)]["version"], version)

    def test_replacement_during_chunk_preparation_discards_old_results(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        self.run_split(self.put_pdf("guide.pdf", data))
        part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(part, "# Old\n")
        split_markdown = processing.split_markdown

        def replace(text):
            self.run_split(self.put_pdf("guide.pdf", data + b"\n"))
            return split_markdown(text)

        with patch.object(processing, "split_markdown", side_effect=replace):
            self.run_chunk(part[:-4] + ".md")
        self.assertFalse(any(bucket == "chunks" for bucket, _ in self.s3.objects))
        self.assertNotIn(("markdown", part[:-4] + ".md"), self.s3.objects)

    def test_completion_events_publish_only_complete_current_revision(self):
        with pymupdf.open() as pdf:
            pdf.new_page()
            data = pdf.tobytes()
        key = "guide.pdf"
        self.run_split(self.put_pdf(key, data))
        old_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
        self.run_convert(old_part, "# Old\n")
        self.run_chunk(old_part[:-4] + ".md")
        old_marker = next(name for bucket, name in self.s3.objects
                          if bucket == "chunks" and name.startswith("__completion__/"))
        old_event = self.object_event("chunks", old_marker)
        source_id = self.coordination.source_id(key)
        manifest_key = f"guide/source-{source_id}__manifest.json"
        with patch.object(staging, "s3", self.s3), \
             patch.object(staging, "coordination", self.coordination), \
             patch.dict(os.environ, {"CHUNKS_BUCKET": "chunks", "STAGING_BUCKET": "staging"}):
            staging.lambda_handler(old_event, None)
            old_manifest = json.loads(self.s3.objects[("staging", manifest_key)]["body"])
            self.run_split(self.put_pdf(key, data + b"\n"))
            self.assertEqual(
                json.loads(self.s3.objects[("staging", manifest_key)]["body"]), old_manifest,
            )
            new_part = next(name for bucket, name in self.s3.objects if bucket == "parts")
            self.run_convert(new_part, "# New\n")
            self.run_chunk(new_part[:-4] + ".md")
            marker = next(name for bucket, name in self.s3.objects
                          if bucket == "chunks" and name.startswith("__completion__/"))
            staging.lambda_handler(self.object_event("chunks", marker), None)
            new_manifest = json.loads(self.s3.objects[("staging", manifest_key)]["body"])
            self.assertNotEqual(new_manifest["generation"], old_manifest["generation"])
            staging.lambda_handler(old_event, None)
            self.assertEqual(
                json.loads(self.s3.objects[("staging", manifest_key)]["body"]), new_manifest,
            )
            for entry in old_manifest["chunks"]:
                self.assertIn(("staging", entry["key"], entry["version_id"]), self.s3.versions)

    def test_missing_etag_and_non_pdf_events(self):
        messages = {"Records": [{"body": json.dumps({"Event": "s3:TestEvent"})}]}
        messages["Records"].extend(event("downloads", "readme.txt")["Records"])
        with patch.dict(os.environ, {"DESTINATION_BUCKET": "parts"}):
            processing.split_handler(messages, None)
            with self.assertRaisesRegex(ValueError, "Missing ETag"):
                processing.split_handler(event("downloads", "a.pdf"), None)

    def test_split_rejects_mismatched_etag(self):
        source_event = self.put_pdf("guide.pdf", b"pdf")
        obj = json.loads(source_event["Records"][0]["body"])["Records"][0]["s3"]["object"]
        obj["eTag"] = "wrong"
        source_event["Records"][0]["body"] = json.dumps({"Records": [{"s3": {
            "bucket": {"name": "downloads"}, "object": obj,
        }}]})
        with self.assertRaisesRegex(ValueError, "ETag mismatch"):
            self.run_split(source_event)

    def test_chunking_preserves_tables_fences_and_oversized_text(self):
        text = "# Topic\n\n" + ("Intro.\n\n" * 20) + "| A | B |\n| 1 | 2 |\n\n"
        text += "```python\n# not a heading\n\nprint('hello')\n```\n\n" + "x" * 220
        with patch.object(processing, "CHUNK_LIMIT", 100):
            chunks = processing.split_markdown(text)
        for chunk in chunks:
            if chunk.startswith("# Topic (continued)\n\n"):
                chunk = chunk.removeprefix("# Topic (continued)\n\n")
            self.assertLessEqual(len(chunk), 100)
        self.assertTrue(any("| A | B |\n| 1 | 2 |" in chunk for chunk in chunks))
        self.assertTrue(any("```python\n# not a heading\n\nprint('hello')\n```" in chunk
                            for chunk in chunks))
        self.assertEqual(sum(chunk.count("x") for chunk in chunks), 220)
        self.assertTrue(any("(continued)" in chunk for chunk in chunks))


class ProcessingStackTest(unittest.TestCase):
    def test_queues_notifications_and_buckets(self):
        app = App()
        coordination = AlexandriaCoordinationStack(app, "Coordination")
        download = AlexandriaDownloadStack(
            app, "Download", coordination_table=coordination.table,
            coordination_layer=coordination.layer,
        )
        stack = AlexandriaProcessingStack(
            app, "Processing", download_bucket_name=download.bucket_name,
            cleanup_function_name=download.cleanup_function_name,
            coordination_table=coordination.table,
        )
        template = Template.from_stack(stack)
        download_template = Template.from_stack(download)
        download_template.resource_count_is("AWS::SQS::Queue", 0)
        template.resource_count_is("AWS::SQS::Queue", 6)
        template.resource_count_is("AWS::Lambda::EventSourceMapping", 3)
        for resource in template.find_resources("AWS::Lambda::EventSourceMapping").values():
            self.assertEqual(resource["Properties"]["FunctionResponseTypes"],
                             ["ReportBatchItemFailures"])
        template.has_resource_properties("AWS::SQS::Queue", {
            "VisibilityTimeout": 5400, "MessageRetentionPeriod": 1209600,
            "RedrivePolicy": Match.object_like({"maxReceiveCount": 100}),
        })
        for stack_template in (download_template, template):
            for logical_id, resource in stack_template.find_resources("AWS::S3::Bucket").items():
                props = resource["Properties"]
                self.assertEqual(props["VersioningConfiguration"], {"Status": "Enabled"})
                self.assertEqual(props["LifecycleConfiguration"]["Rules"][0], {
                    "Status": "Enabled", "NoncurrentVersionExpiration": {"NoncurrentDays": 7},
                    **({"ExpirationInDays": 365 if logical_id.startswith("ConversionCache") else 60}
                       if stack_template is template else {}),
                })
        template.has_resource_properties("AWS::Lambda::Function", {
            "ImageConfig": {"Command": ["processing.convert_handler"]},
            "Environment": {"Variables": Match.object_like({
                "CONVERSION_CACHE_BUCKET": Match.any_value(),
            })},
        })
        convert_function = next(
            resource for resource in template.find_resources("AWS::Lambda::Function").values()
            if resource["Properties"].get("ImageConfig", {}).get("Command")
            == ["processing.convert_handler"]
        )
        convert_role = convert_function["Properties"]["Role"]["Fn::GetAtt"][0]
        cache_id = next(logical_id for logical_id in template.find_resources("AWS::S3::Bucket")
                        if logical_id.startswith("ConversionCache"))
        convert_policy = next(
            resource["Properties"]["PolicyDocument"]
            for resource in template.find_resources("AWS::IAM::Policy").values()
            if resource["Properties"]["Roles"] == [{"Ref": convert_role}]
        )
        for action in ("s3:GetObject*", "s3:PutObject"):
            self.assertTrue(any(
                action in statement.get("Action", [])
                and cache_id in json.dumps(statement.get("Resource", ""))
                for statement in convert_policy["Statement"]
            ))
        for handler in ("split_handler", "convert_handler", "chunk_handler"):
            template.has_resource_properties("AWS::Lambda::Function", {
                "PackageType": "Image", "Timeout": 900,
                "Architectures": ["x86_64"],
                "EphemeralStorage": {"Size": 1024},
                "ImageConfig": {"Command": [f"processing.{handler}"]},
                "Environment": {"Variables": Match.object_like({"QUEUE_URL": Match.any_value()})},
            })
        template.has_resource_properties("AWS::Lambda::Function", {
            "ImageConfig": {"Command": ["processing.split_handler"]},
            "MemorySize": 1024,
        })
        for handler in ("convert_handler", "chunk_handler"):
            template.has_resource_properties("AWS::Lambda::Function", {
                "ImageConfig": {"Command": [f"processing.{handler}"]},
                "MemorySize": 512,
            })
        template.has_resource_properties("AWS::Lambda::EventSourceMapping", {
            "ScalingConfig": {"MaximumConcurrency": 10},
        })
        template.has_resource_properties("AWS::IAM::Policy", {
            "PolicyDocument": {"Statement": Match.array_with([
                Match.object_like({"Action": Match.array_with(["sqs:ChangeMessageVisibility"])}),
            ])},
        })
        split_function = next(
            resource for resource in template.find_resources("AWS::Lambda::Function").values()
            if resource["Properties"].get("ImageConfig", {}).get("Command")
            == ["processing.split_handler"]
        )
        split_role = split_function["Properties"]["Role"]["Fn::GetAtt"][0]
        chunks_id = next(
            logical_id for logical_id in template.find_resources("AWS::S3::Bucket")
            if logical_id.startswith("Chunks")
        )
        template.has_resource_properties("AWS::IAM::Policy", {
            "Roles": [{"Ref": split_role}],
            "PolicyDocument": {"Statement": Match.array_with([
                Match.object_like({"Action": Match.array_with(["sqs:SendMessage"])}),
                Match.object_like({
                    "Action": Match.array_with(["s3:PutObject"]),
                    "Resource": {
                        "Fn::Join": ["", [{"Fn::GetAtt": [chunks_id, "Arn"]}, "/*"]],
                    },
                }),
            ])},
        })
        template.resource_count_is("Custom::S3BucketNotifications", 3)
        assembly = app.synth()
        dependencies = assembly.get_stack_artifact(stack.artifact_id).dependencies
        self.assertIn(download.artifact_id, [dependency.id for dependency in dependencies])


if __name__ == "__main__":
    unittest.main()
