import hashlib
import importlib.util
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import aws_cdk as cdk
import boto3
from aws_cdk.assertions import Match, Template

from test_alexandria_support import FakeCoordination, FakeS3
from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_download import AlexandriaDownloadStack


class DownloadStackTest(unittest.TestCase):
    def test_resources(self):
        app = cdk.App()
        coordination = AlexandriaCoordinationStack(app, "Coordination")
        template = Template.from_stack(AlexandriaDownloadStack(
            app, "Download", coordination_table=coordination.table,
            coordination_layer=coordination.layer,
        ))
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "download.lambda_handler",
            "Runtime": "python3.15",
            "Architectures": ["arm64"],
            "Timeout": 900,
            "MemorySize": 512,
            "EphemeralStorage": {"Size": 1024},
            "ReservedConcurrentExecutions": 1,
            "Environment": {"Variables": Match.object_like({"TABLE_NAME": "pdf"})},
        })
        template.has_resource_properties("AWS::S3::Bucket", {
            "PublicAccessBlockConfiguration": {
                "BlockPublicAcls": True,
                "BlockPublicPolicy": True,
                "IgnorePublicAcls": True,
                "RestrictPublicBuckets": True,
            },
            "VersioningConfiguration": {"Status": "Enabled"},
            "LifecycleConfiguration": {"Rules": [{
                "Status": "Enabled", "NoncurrentVersionExpiration": {"NoncurrentDays": 7},
            }]},
        })
        template.has_resource_properties("AWS::Events::Rule", {
            "ScheduleExpression": "cron(0 0 * * ? *)",
            "State": "ENABLED",
        })
        template.resource_count_is("AWS::Logs::LogGroup", 1)
        for action in [
            ["dynamodb:Query", "dynamodb:UpdateItem"],
            Match.array_with(["s3:PutObject"]),
            Match.array_with(["logs:PutLogEvents"]),
        ]:
            template.has_resource_properties("AWS::IAM::Policy", {
                "PolicyDocument": {"Statement": Match.array_with([
                    Match.object_like({"Action": action}),
                ])},
            })


spec = importlib.util.spec_from_file_location(
    "download_handler", Path(__file__).parents[1] / "download/download.py"
)
handler = importlib.util.module_from_spec(spec)
with patch.object(boto3, "resource"), patch.object(boto3, "client"):
    spec.loader.exec_module(handler)


def response(data, status=200):
    result = Mock()
    result.status = status
    result.read.return_value = data
    result.stream.return_value = [data]
    return result


class DownloadHandlerTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work_dir = Path(self.temp.name) / "work"
        self.work_dir.mkdir()
        self.work_patch = patch.object(handler, "WORK_DIR", self.work_dir)
        self.work_patch.start()
        self.addCleanup(self.work_patch.stop)
        self.coordination_patch = patch.object(handler, "coordination", FakeCoordination())
        self.coordination_patch.start()
        self.addCleanup(self.coordination_patch.stop)
        self.item = {
            "pk": "PDF#", "sk": "PDF#guide.pdf", "fname": "guide.pdf",
            "rss": "https://example.com/feed", "link": "https://example.com/guide.pdf",
            "lastupdate": "TBD",
        }

    def test_newest_rss_date_is_not_assumed_to_be_first(self):
        feed = b"""<rss><channel>
            <item><pubDate>Wed, 01 Jan 2025 00:00:00 GMT</pubDate></item>
            <item><pubDate>Tue, 31 Dec 2024 20:00:00 -0500</pubDate></item>
        </channel></rss>"""
        with patch.object(handler.http, "request", return_value=response(feed)):
            self.assertEqual(handler.newest_rss_date(self.item["rss"]),
                             "Tue, 31 Dec 2024 20:00:00 -0500")

    def test_upload_before_update_and_cleanup(self):
        table = Mock()
        s3 = Mock()
        s3.head_object.return_value = {"VersionId": "old", "Metadata": {"sha256": "0" * 64}}
        invoke = Mock()
        invoke.invoke.return_value = {"Payload": io.BytesIO(b'{"status":"ok"}')}
        order = Mock()
        order.attach_mock(invoke, "lambda")
        order.attach_mock(s3, "s3")
        order.attach_mock(table, "table")
        pdf = response(b"%PDF-1.7\ncontent")
        with patch.object(handler, "newest_rss_date", return_value="new date"), \
             patch.object(handler.http, "request", return_value=pdf), \
             patch.object(handler, "s3", s3), \
             patch.object(handler, "lambda_client", invoke), \
             patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
            handler.process_item(table, "bucket", self.item)
        self.assertEqual([entry[0] for entry in order.mock_calls],
                         ["s3.head_object", "lambda.invoke", "s3.upload_file", "table.update_item"])
        self.assertEqual(s3.upload_file.call_args.args[1:], ("bucket", "guide.pdf"))
        self.assertEqual(s3.upload_file.call_args.kwargs["ExtraArgs"]["Metadata"], {
            "sha256": hashlib.sha256(b"%PDF-1.7\ncontent").hexdigest(),
        })
        self.assertEqual(table.update_item.call_args.kwargs["ExpressionAttributeValues"],
                         {":date": "new date"})
        self.assertEqual(list(self.work_dir.iterdir()), [])

    def test_unchanged_date_skips_download(self):
        table = Mock()
        with patch.object(handler, "newest_rss_date", return_value="TBD"), \
             patch.object(handler, "download_pdf") as download, \
             patch.object(handler, "lambda_client") as invoke:
            handler.process_item(table, "bucket", self.item)
        download.assert_not_called()
        invoke.invoke.assert_not_called()
        table.update_item.assert_not_called()

    def test_manual_download_runs_once_and_can_be_reenabled(self):
        item = {key: value for key, value in self.item.items()
                if key not in ("rss", "lastupdate")}
        item["download_pending"] = True
        data = b"%PDF-1.7\ncontent"
        s3, table, invoke = FakeS3(), Mock(), Mock()
        invoke.invoke.side_effect = lambda **kwargs: {"Payload": io.BytesIO(b"{}")}
        table.update_item.side_effect = lambda **kwargs: item.update(
            download_pending=kwargs["ExpressionAttributeValues"][":pending"]
        )
        with patch.object(handler, "newest_rss_date") as rss, \
             patch.object(handler.http, "request", side_effect=lambda *args, **kwargs: response(data)) as get, \
             patch.object(handler, "s3", s3), \
             patch.object(handler, "lambda_client", invoke), \
             patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
            handler.process_item(table, "bucket", item)
            version = s3.head_object("bucket", "guide.pdf")["VersionId"]
            self.assertFalse(item["download_pending"])
            handler.process_item(table, "bucket", item)
            self.assertEqual(get.call_count, 1)
            item["download_pending"] = True
            handler.process_item(table, "bucket", item)
            self.assertEqual(s3.head_object("bucket", "guide.pdf")["VersionId"], version)
            item["download_pending"] = True
            data = b"%PDF-1.7\nchanged"
            handler.process_item(table, "bucket", item)

        self.assertEqual(get.call_count, 3)
        self.assertFalse(item["download_pending"])
        self.assertNotEqual(s3.head_object("bucket", "guide.pdf")["VersionId"], version)
        self.assertEqual(s3.objects[("bucket", "guide.pdf")]["body"], data)
        self.assertEqual(invoke.invoke.call_count, 2)
        self.assertEqual(table.update_item.call_count, 3)
        self.assertIn("attribute_not_exists(rss)", table.update_item.call_args.kwargs["ConditionExpression"])
        rss.assert_not_called()

    def test_manual_failure_stays_pending_and_invalid_flag_is_reported(self):
        item = {key: value for key, value in self.item.items()
                if key not in ("rss", "lastupdate")}
        item["download_pending"] = True
        table = Mock()
        s3 = Mock()
        s3.head_object.return_value = {"VersionId": "old"}
        with patch.object(handler, "s3", s3), \
             patch.object(handler, "download_pdf", side_effect=OSError("download failed")):
            with self.assertRaisesRegex(OSError, "download failed"):
                handler.process_item(table, "bucket", item)
        self.assertTrue(item["download_pending"])
        table.update_item.assert_not_called()

        s3.head_object.return_value = {"VersionId": "old", "Metadata": {"sha256": "0" * 64}}
        s3.upload_file.side_effect = OSError("upload failed")
        invoke = Mock()
        invoke.invoke.return_value = {"Payload": io.BytesIO(b"{}")}
        with patch.object(handler, "s3", s3), \
             patch.object(handler.http, "request", return_value=response(b"%PDF-1.7\ncontent")), \
             patch.object(handler, "lambda_client", invoke), \
             patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
            with self.assertRaisesRegex(OSError, "upload failed"):
                handler.process_item(table, "bucket", item)
        self.assertTrue(item["download_pending"])
        table.update_item.assert_not_called()

        for value in (None, "true", 1):
            with self.subTest(value=value):
                item["download_pending"] = value
                with self.assertRaisesRegex(ValueError, "boolean download_pending"):
                    handler.process_item(table, "bucket", item)

    def test_rss_takes_precedence_over_manual_flag(self):
        item = dict(self.item, download_pending=False)
        with patch.object(handler, "newest_rss_date", return_value="TBD") as rss:
            handler.process_item(Mock(), "bucket", item)
        rss.assert_called_once_with(item["rss"])

    def test_identical_pdf_preserves_version_and_state_with_or_without_metadata(self):
        data = b"%PDF-1.7\nsame content"
        for metadata in ({}, {"sha256": hashlib.sha256(data).hexdigest()}):
            with self.subTest(metadata=metadata):
                s3, table = FakeS3(), Mock()
                version = s3.put_object("bucket", "guide.pdf", data, "application/pdf", metadata)
                source = handler.coordination.source_id("guide.pdf")
                handler.coordination.put_state(source, status="ready", version=version["VersionId"])
                before = dict(handler.coordination.state(source))
                with patch.object(handler, "newest_rss_date", return_value="new"), \
                     patch.object(handler.http, "request", return_value=response(data)), \
                     patch.object(handler, "s3", s3), \
                     patch.object(handler, "lambda_client") as invoke, \
                     self.assertLogs(handler.logger, "INFO") as logs:
                    handler.process_item(table, "bucket", self.item)
                self.assertEqual(s3.head_object("bucket", "guide.pdf")["VersionId"],
                                 version["VersionId"])
                self.assertEqual(handler.coordination.state(source), before)
                invoke.invoke.assert_not_called()
                table.update_item.assert_called_once()
                self.assertIn("PdfContentUnchanged", "\n".join(logs.output))
                if not metadata:
                    self.assertEqual(s3.requests[0]["VersionId"], version["VersionId"])
                else:
                    self.assertEqual(s3.requests, [])

    def test_missing_or_blocked_pdf_is_uploaded_even_with_identical_content(self):
        data = b"%PDF-1.7\nsame content"
        for existing in (False, True):
            with self.subTest(existing=existing):
                s3, table, invoke = FakeS3(), Mock(), Mock()
                if existing:
                    version = s3.put_object("bucket", "guide.pdf", data, "application/pdf",
                                            {"sha256": hashlib.sha256(data).hexdigest()})
                    handler.coordination.put_state(
                        handler.coordination.source_id("guide.pdf"),
                        status="blocked", version=version["VersionId"],
                    )
                invoke.invoke.return_value = {"Payload": io.BytesIO(b"{}")}
                with patch.object(handler, "newest_rss_date", return_value="new"), \
                     patch.object(handler.http, "request", return_value=response(data)), \
                     patch.object(handler, "s3", s3), \
                     patch.object(handler, "lambda_client", invoke), \
                     patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
                    handler.process_item(table, "bucket", self.item)
                invoke.invoke.assert_called_once()
                table.update_item.assert_called_once()
                self.assertEqual(s3.objects[("bucket", "guide.pdf")]["body"], data)
                if existing:
                    self.assertNotEqual(s3.head_object("bucket", "guide.pdf")["VersionId"],
                                        version["VersionId"])

    def test_stored_pdf_read_failure_preserves_intermediates_and_date(self):
        table, s3 = Mock(), Mock()
        s3.head_object.return_value = {"VersionId": "old"}
        s3.get_object.side_effect = OSError("read failed")
        with patch.object(handler, "newest_rss_date", return_value="new"), \
             patch.object(handler.http, "request", return_value=response(b"%PDF-1.7\ncontent")), \
             patch.object(handler, "s3", s3), \
             patch.object(handler, "lambda_client") as invoke:
            with self.assertRaisesRegex(OSError, "read failed"):
                handler.process_item(table, "bucket", self.item)
        invoke.invoke.assert_not_called()
        s3.upload_file.assert_not_called()
        table.update_item.assert_not_called()
        self.assertIsNone(handler.coordination.state(handler.coordination.source_id("guide.pdf")))

    def test_invalid_pdf_or_upload_failure_does_not_update(self):
        for data, upload_error in [(b"<html>not a PDF</html>", None),
                                   (b"%PDF-1.7\ncontent", OSError("upload failed"))]:
            with self.subTest(data=data):
                table = Mock()
                s3 = Mock()
                s3.head_object.return_value = {
                    "VersionId": "old", "Metadata": {"sha256": "0" * 64},
                }
                s3.upload_file.side_effect = upload_error
                invoke = Mock()
                invoke.invoke.return_value = {"Payload": io.BytesIO(b"{}")}
                with patch.object(handler, "newest_rss_date", return_value="new"), \
                     patch.object(handler.http, "request", return_value=response(data)), \
                     patch.object(handler, "s3", s3), \
                     patch.object(handler, "lambda_client", invoke), \
                     patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
                    with self.assertRaises((ValueError, OSError)):
                        handler.process_item(table, "bucket", self.item)
                table.update_item.assert_not_called()
                if not data.startswith(b"%PDF"):
                    invoke.invoke.assert_not_called()
                    self.assertIsNone(handler.coordination.state(
                        handler.coordination.source_id("guide.pdf")
                    ))
                self.assertEqual(list(self.work_dir.iterdir()), [])

    def test_cleanup_failure_after_download_prevents_upload_and_update(self):
        table, invoke = Mock(), Mock()
        s3 = Mock()
        s3.head_object.return_value = {"VersionId": "old", "Metadata": {"sha256": "0" * 64}}
        invoke.invoke.return_value = {
            "FunctionError": "Unhandled", "Payload": io.BytesIO(b"cleanup error"),
        }
        with patch.object(handler, "newest_rss_date", return_value="new"), \
             patch.object(handler, "lambda_client", invoke), \
             patch.object(handler, "s3", s3), \
             patch.object(handler.http, "request", return_value=response(b"%PDF-1.7\ncontent")), \
             patch.dict(os.environ, {"CLEANUP_FUNCTION_NAME": "cleanup"}):
            with self.assertRaisesRegex(RuntimeError, "cleanup error"):
                handler.process_item(table, "bucket", self.item)
        s3.upload_file.assert_not_called()
        table.update_item.assert_not_called()
        self.assertEqual(handler.coordination.state(
            handler.coordination.source_id(self.item["fname"])
        )["status"], "blocked")

    def test_handler_paginates_continues_after_failure_and_cleans_stale_files(self):
        (self.work_dir / "stale").write_text("stale")
        table = Mock()
        other = dict(self.item, sk="PDF#other.pdf")
        table.query.side_effect = [
            {"Items": [self.item], "LastEvaluatedKey": {"pk": "PDF#", "sk": "PDF#guide.pdf"}},
            {"Items": [other]},
        ]
        with patch.dict(os.environ, {"TABLE_NAME": "pdf", "BUCKET_NAME": "bucket"}), \
             patch.object(handler.dynamodb, "Table", return_value=table), \
             patch.object(handler, "process_item", side_effect=[ValueError("broken"), None]) as process:
            with self.assertRaisesRegex(RuntimeError, "1 PDF record"):
                handler.lambda_handler({}, None)
        self.assertEqual(process.call_count, 2)
        self.assertEqual(table.query.call_args_list[1].kwargs["ExclusiveStartKey"],
                         {"pk": "PDF#", "sk": "PDF#guide.pdf"})
        self.assertFalse(self.work_dir.exists())

    def test_feed_failures_are_reported(self):
        for result in [response(b"", status=500), response(b"<rss><channel/></rss>"),
                       response(b"x" * (handler.MAX_FEED_BYTES + 1))]:
            with self.subTest(status=result.status), \
                 patch.object(handler.http, "request", return_value=result):
                with self.assertRaises(ValueError):
                    handler.newest_rss_date(self.item["rss"])
                result.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
