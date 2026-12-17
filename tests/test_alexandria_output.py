import hashlib
import importlib.util
import json
import os
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import patch
from urllib.parse import quote_plus

import boto3
from aws_cdk import App, Environment, Stack
from aws_cdk.assertions import Match, Template
from aws_cdk import aws_sqs as sqs

from test_alexandria_support import FakeCoordination, FakeS3
from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_output import AlexandriaOutputStack


spec = importlib.util.spec_from_file_location(
    "output", Path(__file__).parents[1] / "output/output.py"
)
output = importlib.util.module_from_spec(spec)
with patch.object(boto3, "client"):
    spec.loader.exec_module(output)


class OutputTest(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.coordination = FakeCoordination()
        self.source_key = "guides/a.pdf"
        self.manifest_key = f"a/source-{self.coordination.source_id(self.source_key)}__manifest.json"
        self.revision = "a" * 64
        self.generation = "b" * 64
        self.prefix = (
            self.manifest_key[:-len("manifest.json")]
            + f"revision-{self.revision}__generation-{self.generation}__"
        )
        self.staging_version = self.s3.put_object(
            "staging", self.manifest_key, b"{}", "application/json",
        )["VersionId"]
        self.analyzed_version = self.s3.put_object(
            "analyzed", self.manifest_key, b"{}", "application/json",
        )["VersionId"]
        self.chunks = []
        for part, number, text in (
            (2, 1, "### Second\n\nTwo.\n"),
            (1, 2, output.NO_CONTENT + "\n"),
            (1, 1, "### First\n\nOne.\n"),
        ):
            key = f"{self.prefix}part-{part:06d}-chunk-{number:06d}-{'c' * 64}.md"
            body = (f"> Source: {self.source_key}\n> Part: original.pdf\n"
                    f"> Chunk {number} of 2\n\n{text}").encode()
            version = self.s3.put_object("reviewed", key, body, "text/markdown")["VersionId"]
            report_key = f"reports/{part}-{number}.json"
            report_version = self.s3.put_object(
                "reviewed", report_key, b'{"issues":[]}', "application/json",
            )["VersionId"]
            self.chunks.append({
                "key": key, "version_id": version, "sha256": hashlib.sha256(body).hexdigest(),
                "report_key": report_key, "report_version": report_version,
            })
        self.manifest = {
            "source_key": self.source_key, "revision": self.revision,
            "generation": self.generation, "staging_manifest_version": self.staging_version,
            "analyzed_manifest_version": self.analyzed_version, "chapter_title": "AWS Example",
            "chunks": self.chunks,
        }
        self.version = self.publish_manifest()
        for attribute, value in (("s3", self.s3), ("coordination", self.coordination)):
            change = patch.object(output, attribute, value)
            change.start()
            self.addCleanup(change.stop)
        environment = patch.dict(os.environ, {
            "ANALYZED_BUCKET": "analyzed", "STAGING_BUCKET": "staging",
            "REVIEWED_BUCKET": "reviewed", "OUTPUT_BUCKET": "output", "QUEUE_URL": "queue-url",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def publish_manifest(self):
        return self.s3.put_object(
            "reviewed", self.manifest_key, json.dumps(self.manifest).encode(), "application/json",
        )["VersionId"]

    def event(self, version):
        return {"Records": [{"messageId": "message", "receiptHandle": "receipt",
                             "body": json.dumps({"Records": [{"s3": {"object": {
            "key": quote_plus(self.manifest_key), "versionId": version,
        }}}]})}]}

    def test_assembles_versioned_chunks_in_order_without_generated_text(self):
        result = output.lambda_handler(self.event(self.version), None)
        self.assertEqual(result, {"batchItemFailures": []})
        item = self.s3.objects[("output", "guides/a.pdf.md")]
        self.assertEqual(item["body"], b"## AWS Example\n\n### First\n\nOne.\n\n### Second\n\nTwo.\n")
        self.assertEqual(item["metadata"]["manifest-version"], self.version)
        requests = [r for r in self.s3.requests if r["Key"].endswith(".md")]
        self.assertCountEqual([r["VersionId"] for r in requests],
                              [chunk["version_id"] for chunk in self.chunks])

    def test_parallel_reads_complete_out_of_order_without_reordering_output(self):
        later_read = Event()
        first = self.chunks[2]["key"]
        later = self.chunks[0]["key"]
        read = output.read_reviewed_chunk
        completed = []

        def delayed(chunk):
            if chunk["key"] == first and not later_read.wait(5):
                raise AssertionError("Later chunk was not fetched concurrently")
            result = read(chunk)
            completed.append(chunk["key"])
            if chunk["key"] == later:
                later_read.set()
            return result

        with patch.object(output, "read_reviewed_chunk", side_effect=delayed):
            output.lambda_handler(self.event(self.version), None)
        self.assertLess(completed.index(later), completed.index(first))
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"],
                         b"## AWS Example\n\n### First\n\nOne.\n\n### Second\n\nTwo.\n")

    def test_flagged_fragments_have_numbered_boundaries_and_use_report_version(self):
        flagged = self.chunks[2]
        report_version = self.s3.put_object(
            "reviewed", flagged["report_key"],
            b'{"issues":["Missing step.\\nCheck permission."]}', "application/json",
        )["VersionId"]
        flagged["report_version"] = report_version
        self.s3.put_object("reviewed", flagged["report_key"], b'{"issues":[]}', "application/json")
        self.version = self.publish_manifest()
        output.lambda_handler(self.event(self.version), None)
        chapter = self.s3.objects[("output", "guides/a.pdf.md")]["body"].decode()
        self.assertIn(
            "> [!WARNING]\n> <mark>Review 1 starts</mark>\n> Missing step.\n> Check permission.\n\n"
            "### First\n\nOne.\n\n> [!WARNING]\n> <mark>Review 1 ends</mark>", chapter,
        )
        self.assertNotIn("Review 2", chapter)

    def test_missing_issue_report_preserves_previous_output(self):
        self.s3.put_object("output", "guides/a.pdf.md", b"existing", "text/markdown")
        del self.manifest["chunks"][0]["report_version"]
        self.version = self.publish_manifest()
        with self.assertRaisesRegex(ValueError, "no issue report"):
            output.lambda_handler(self.event(self.version), None)
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"], b"existing")

    def test_unique_quote_marks_only_its_paragraph(self):
        text = "### Intro\n\nBefore.\n\nThe unique sentence is here.\n\nAfter.\n"
        result, count = output.mark_reviews(text, [
            {"description": "Check this.", "quote": "unique sentence"},
        ], 0)
        self.assertEqual(count, 1)
        self.assertIn("Before.\n\n> [!WARNING]\n> <mark>Review 1 starts</mark>", result)
        self.assertIn("> <mark>unique sentence</mark>", result)
        self.assertIn("<mark>The unique sentence is here.</mark>\n\n"
                      "> [!WARNING]\n> <mark>Review 1 ends</mark>\n\nAfter.", result)

    def test_older_review_with_trailing_end_marker_is_cleaned(self):
        self.assertEqual(output.content(b"### Topic\n\nText.\n<<<END>>>\n"),
                         "### Topic\n\nText.\n")

    def test_ambiguous_or_code_quote_marks_whole_fragment(self):
        for text, quote in (
            ("repeat\n\nrepeat", "repeat"),
            ("Before\n\n```\ncode\n```\n\nAfter", "code"),
            ("First\n\nSecond", "missing"),
        ):
            marked, _ = output.mark_reviews(text, [{"description": "Check.", "quote": quote}], 0)
            self.assertTrue(marked.startswith("> [!WARNING]\n> <mark>Review 1 starts</mark>"))
            self.assertTrue(marked.endswith("> <mark>Review 1 ends</mark>"))
            self.assertIn(text, marked)

    def test_quote_in_list_preserves_markdown_and_escapes_warning_excerpt(self):
        text = "Before\n\n- Use `a < b`.\n\nAfter"
        result, _ = output.mark_reviews(text, [
            {"description": "Check the comparison.", "quote": "`a < b`"},
        ], 0)
        self.assertIn("> <mark>`a &lt; b`</mark>", result)
        self.assertIn("- Use `a < b`.", result)

    def test_manual_assembly_uses_existing_verified_manifest(self):
        self.assertEqual(output.lambda_handler({"source_key": self.source_key}, None)["status"],
                         "assembled")

    def test_busy_lock_defers_queue_message(self):
        with patch.object(output, "assemble", side_effect=self.coordination.LockBusy("busy")), \
             patch.object(output, "sqs") as sqs:
            result = output.lambda_handler(self.event(self.version), None)
        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "message"}]})
        sqs.change_message_visibility.assert_called_once_with(
            QueueUrl="queue-url", ReceiptHandle="receipt", VisibilityTimeout=30,
        )

    def test_assembly_reads_manifest_version_not_newer_chunk(self):
        chunk = self.chunks[2]
        self.s3.put_object("reviewed", chunk["key"], b"newer", "text/markdown")
        output.lambda_handler(self.event(self.version), None)
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"],
                         b"## AWS Example\n\n### First\n\nOne.\n\n### Second\n\nTwo.\n")

    def test_superseded_analysis_does_not_replace_output(self):
        self.s3.put_object("output", "guides/a.pdf.md", b"existing", "text/markdown")
        self.s3.put_object("analyzed", self.manifest_key, b"new", "application/json")
        self.assertEqual(output.lambda_handler(self.event(self.version), None),
                         {"batchItemFailures": []})
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"], b"existing")

    def test_stale_manifest_events_do_not_replace_output(self):
        self.s3.put_object("output", "guides/a.pdf.md", b"existing", "text/markdown")
        old = self.version
        self.version = self.publish_manifest()
        self.assertEqual(output.lambda_handler(self.event(old), None), {"batchItemFailures": []})
        self.s3.put_object("staging", self.manifest_key, b"new", "application/json")
        self.assertEqual(output.lambda_handler(self.event(self.version), None),
                         {"batchItemFailures": []})
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"], b"existing")

    def test_invalid_chunk_preserves_previous_output(self):
        self.s3.put_object("output", "guides/a.pdf.md", b"existing", "text/markdown")
        self.manifest["chunks"][0]["sha256"] = "0" * 64
        self.version = self.publish_manifest()
        with self.assertRaisesRegex(ValueError, "does not match manifest hash"):
            output.lambda_handler(self.event(self.version), None)
        self.assertEqual(self.s3.objects[("output", "guides/a.pdf.md")]["body"], b"existing")

    def test_duplicate_chunk_position_is_rejected(self):
        self.manifest["chunks"].append(dict(self.manifest["chunks"][0]))
        self.version = self.publish_manifest()
        with self.assertRaisesRegex(ValueError, "Duplicate chunk position"):
            output.lambda_handler(self.event(self.version), None)


class OutputStackTest(unittest.TestCase):
    def test_output_resources(self):
        app = App()
        env = Environment(account="123456789012", region="us-east-2")
        coordination = AlexandriaCoordinationStack(app, "Coordination", env=env)
        review_queue = sqs.Queue(Stack(app, "Review", env=env), "ReviewQueue")
        stack = AlexandriaOutputStack(
            app, "Output", reviewed_bucket_name="reviewed",
            analyzed_bucket_name="analyzed", staging_bucket_name="staging",
            coordination_table=coordination.table, coordination_layer=coordination.layer,
            review_queue=review_queue,
            env=env,
        )
        template = Template.from_stack(stack)
        template.has_resource_properties("AWS::S3::Bucket", {
            "BucketName": "alexandria-output-123456789012-us-east-2",
            "VersioningConfiguration": {"Status": "Enabled"},
        })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "output.lambda_handler", "Timeout": 900, "Runtime": "python3.15",
            "MemorySize": 512,
            "EphemeralStorage": {"Size": 512},
        })
        template.has_resource_properties("AWS::Lambda::EventSourceMapping", {
            "FunctionResponseTypes": ["ReportBatchItemFailures"],
        })
        template.has_resource_properties("AWS::IAM::Policy", {
            "PolicyDocument": {"Statement": Match.array_with([
                Match.object_like({"Action": Match.array_with(["sqs:ChangeMessageVisibility"])}),
            ])},
        })
        template.has_resource_properties("AWS::SQS::Queue", {
            "VisibilityTimeout": 5400,
            "RedrivePolicy": Match.object_like({"maxReceiveCount": 100}),
        })
        template.has_resource_properties("Custom::S3BucketNotifications", {
            "NotificationConfiguration": {"QueueConfigurations": [Match.object_like({
                "Events": ["s3:ObjectCreated:*"],
                "Filter": {"Key": {"FilterRules": [{"Name": "suffix", "Value": "__manifest.json"}]}},
            })]},
        })
