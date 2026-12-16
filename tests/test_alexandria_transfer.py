import hashlib
import io
import importlib.util
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import quote_plus

import boto3
from aws_cdk import App
from aws_cdk.assertions import Match, Template
from botocore.exceptions import ClientError

from test_alexandria_support import FakeCoordination, FakeS3
from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_transfer import AlexandriaTransferStack


spec = importlib.util.spec_from_file_location(
    "transfer", Path(__file__).parents[1] / "transfer/transfer.py"
)
transfer = importlib.util.module_from_spec(spec)
with patch.object(boto3, "client"):
    spec.loader.exec_module(transfer)

MODEL = "global.amazon.nova-2-lite-v1:0"


class FakeStreamingBody(io.BytesIO):
    def iter_lines(self):
        while line := self.readline():
            yield line.rstrip(b"\r\n")

    def __iter__(self):
        while chunk := self.read(1024):
            yield chunk


class TransferFakeS3(FakeS3):
    def get_object(self, **args):
        result = super().get_object(**args)
        result["Body"] = FakeStreamingBody(result["Body"].read())
        return result


class FakeSQS:
    def __init__(self):
        self.messages = {}
        self.visibility = []

    def send_message(self, QueueUrl, MessageBody):
        self.messages.setdefault(QueueUrl, []).append(json.loads(MessageBody))

    def send_message_batch(self, QueueUrl, Entries):
        for entry in Entries:
            self.send_message(QueueUrl, entry["MessageBody"])
        return {"Successful": Entries}

    def change_message_visibility(self, **args):
        self.visibility.append(args)


class FakeDynamo:
    def __init__(self):
        self.items = {}

    def put_item(self, TableName, Item, ConditionExpression=None):
        if ConditionExpression and (Item["pk"]["S"], Item["sk"]["S"]) in self.items:
            raise ClientError({
                "Error": {"Code": "ConditionalCheckFailedException", "Message": "exists"}
            }, "PutItem")
        self.items[(Item["pk"]["S"], Item["sk"]["S"])] = Item

    def get_item(self, TableName, Key, ConsistentRead):
        item = self.items.get((Key["pk"]["S"], Key["sk"]["S"]))
        return {"Item": item} if item else {}

    def update_item(self, TableName, Key, UpdateExpression, ExpressionAttributeNames,
                    ExpressionAttributeValues, ReturnValues):
        key = (Key["pk"]["S"], Key["sk"]["S"])
        item = self.items.setdefault(key, dict(Key))
        value = int(item.get("failures", {"N": "0"})["N"]) + 1
        item["failures"] = {"N": str(value)}
        item["expires"] = ExpressionAttributeValues[":expires"]
        return {"Attributes": {"failures": item["failures"]}}

    def transact_write_items(self, TransactItems):
        put, update = TransactItems[0]["Put"], TransactItems[1]["Update"]
        put_key = (put["Item"]["pk"]["S"], put["Item"]["sk"]["S"])
        run_key = (update["Key"]["pk"]["S"], update["Key"]["sk"]["S"])
        if put_key in self.items or run_key not in self.items:
            raise ClientError({
                "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
                "CancellationReasons": [
                    {"Code": "ConditionalCheckFailed" if put_key in self.items else "None"},
                    {"Code": "None" if run_key in self.items else "ConditionalCheckFailed"},
                ],
            }, "TransactWriteItems")
        self.items[put_key] = put["Item"]
        run = self.items[run_key]
        run["done"] = {"N": str(int(run["done"]["N"]) + 1)}


class FakeBedrock:
    def __init__(self):
        self.calls = []
        self.response = None

    def converse(self, **args):
        self.calls.append(args)
        if isinstance(self.response, Exception):
            raise self.response
        if self.response:
            return self.response
        return {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nDetail: 30 seconds.\n"}]}},
            "usage": {"inputTokens": 10, "outputTokens": 5},
        }


class FakeBatch:
    def __init__(self):
        self.calls = []
        self.status = "InProgress"
        self.error = None

    def create_model_invocation_job(self, **args):
        self.calls.append(args)
        return {"jobArn": args["jobName"]}

    def get_model_invocation_job(self, **args):
        if self.error:
            raise self.error
        return {"status": self.status}


class TransferTest(unittest.TestCase):
    def setUp(self):
        self.s3 = TransferFakeS3()
        self.sqs = FakeSQS()
        self.dynamodb = FakeDynamo()
        self.bedrock = FakeBedrock()
        self.batch = FakeBatch()
        self.coordination = FakeCoordination()
        self.source_key = "guides/a.pdf"
        source = self.coordination.source_id(self.source_key)
        self.prefix = f"a/source-{source}__"
        self.manifest_key = self.prefix + "manifest.json"
        self.chunks = []
        for number in range(1, 4):
            body = (f"> Source: {self.source_key}\n> Section: Topic {number}\n"
                    f"> Chunk {number} of 3\n\n## Topic {number}\n\nText {number}.").encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        for attribute, value in (
            ("s3", self.s3), ("sqs", self.sqs), ("dynamodb", self.dynamodb),
            ("bedrock", self.bedrock), ("batch_client", self.batch),
            ("coordination", self.coordination),
        ):
            change = patch.object(transfer, attribute, value)
            change.start()
            self.addCleanup(change.stop)
        environment = patch.dict(os.environ, {
            "STAGING_BUCKET": "staging", "ANALYZED_BUCKET": "analyzed",
            "BATCH_BUCKET": "batch", "BATCH_QUEUE_URL": "batch-queue",
            "BATCH_ROLE_ARN": "batch-role",
            "TRACKING_TABLE": "tracking", "ANALYZE_QUEUE_URL": "analyze",
            "VERIFY_QUEUE_URL": "verify", "QUEUE_URL": "own", "MODEL_ID": MODEL,
            "MAX_OUTPUT_TOKENS": "16000",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def publish_manifest(self):
        body = json.dumps({
            "source_key": self.source_key, "source_version": "v", "generation": "g",
            "revision": "r", "chunks": self.chunks,
        }).encode()
        return self.s3.put_object("staging", self.manifest_key, body, "application/json")["VersionId"]

    def analyzed(self, chunk, prompt=None):
        self.s3.put_object("analyzed", chunk["key"], b"done", "text/markdown", {
            "source-sha256": chunk["sha256"], "prompt-sha256": prompt or transfer.PROMPT_SHA256,
            "model-id": MODEL, "sha256": hashlib.sha256(b"done").hexdigest(),
        })

    def manifest_event(self, version):
        return {"Records": [{"body": json.dumps({"Records": [{"s3": {"object": {
            "key": quote_plus(self.manifest_key), "versionId": version,
        }}}]})}]}

    @staticmethod
    def sqs_event(body, number=0):
        return {"Records": [{
            "messageId": str(number), "receiptHandle": f"r{number}", "body": json.dumps(body),
        }]}

    def test_manifest_event_analyzes_pending_chunks_and_verifies_complete_pdf(self):
        self.analyzed(self.chunks[0])
        self.analyzed(self.chunks[1], prompt="0" * 64)
        self.s3.put_object("analyzed", self.prefix + "obsolete.md", b"old", "text/markdown")
        self.s3.put_object("analyzed", "other/untouched.md", b"other", "text/markdown")
        version = self.s3.objects[("staging", self.manifest_key)]["version"]
        [result] = transfer.transfer_handler(self.manifest_event(version), None)
        self.assertEqual((result["queued"], result["skipped"]), (2, 1))
        queued = self.sqs.messages["analyze"]
        self.assertEqual([m["chunk"]["key"] for m in queued],
                         [c["key"] for c in self.chunks[1:]])

        transfer.analyze_handler(self.sqs_event(queued[0], 1), None)
        self.assertNotIn("verify", self.sqs.messages)
        transfer.analyze_handler(self.sqs_event(queued[1], 2), None)
        transfer.analyze_handler(self.sqs_event(queued[0], 3), None)
        self.assertEqual(len(self.bedrock.calls), 2)
        run = self.dynamodb.items[(result["run"], "RUN")]
        self.assertEqual(run["done"]["N"], "2")

        call = self.bedrock.calls[0]
        self.assertEqual(call["modelId"], MODEL)
        self.assertEqual(call["additionalModelRequestFields"], {
            "reasoningConfig": {"type": "disabled"},
        })
        self.assertEqual(call["serviceTier"], {"type": "flex"})
        self.assertTrue(call["messages"][0]["content"][0]["text"].startswith(
            f"<document>\n> Source: {self.source_key}\n"
        ))
        output = self.s3.objects[("analyzed", self.chunks[1]["key"])]
        self.assertTrue(output["body"].decode().startswith(
            f"> Source: {self.source_key}\n> Section: Topic 2\n> Chunk 2 of 3\n\n### Topic"
        ))
        self.assertEqual(output["metadata"]["source-sha256"], self.chunks[1]["sha256"])
        self.assertEqual(output["metadata"]["prompt-sha256"], transfer.PROMPT_SHA256)

        verify_message = self.sqs.messages["verify"][0]
        self.assertEqual(transfer.verify_handler(self.sqs_event(verify_message), None),
                         {"batchItemFailures": []})
        manifest = json.loads(self.s3.objects[("analyzed", self.manifest_key)]["body"])
        self.assertEqual([c["key"] for c in manifest["chunks"]], [c["key"] for c in self.chunks])
        self.assertEqual(manifest["staging_manifest_version"], version)
        self.assertNotIn(("analyzed", self.prefix + "obsolete.md"), self.s3.objects)
        self.assertIn(("analyzed", "other/untouched.md"), self.s3.objects)

    def test_exact_analysis_cache_hit_skips_model_call(self):
        chunk = self.chunks[0]
        transfer.write_model_cache(chunk, {"markdown": "### Cached\n\nReusable notes."})

        result = transfer.transfer_handler({"source_key": self.source_key}, None)

        self.assertEqual(result["cache_candidates"], 1)
        messages = self.sqs.messages["analyze"]
        cached = next(message for message in messages if message.get("cache_hit"))
        self.assertEqual(cached["chunk"]["key"], chunk["key"])
        transfer.analyze_handler(self.sqs_event(cached), None)

        self.assertEqual(self.bedrock.calls, [])
        output = self.s3.objects[("analyzed", chunk["key"])]["body"].decode()
        self.assertTrue(output.startswith(
            f"> Source: {self.source_key}\n> Section: Topic 1\n> Chunk 1 of 3\n\n"
            "### Cached\n"
        ))
        self.assertEqual(
            self.s3.objects[("analyzed", chunk["key"])]["metadata"]["source-sha256"],
            chunk["sha256"],
        )

    def test_analysis_cache_key_is_content_addressed_not_version_addressed(self):
        chunk = self.chunks[0]
        original_cache_key = transfer.model_cache_key(chunk)
        updated_key = chunk["key"].replace("__generation-g__", "__generation-new__")
        self.assertEqual(
            original_cache_key,
            transfer.model_cache_key({**chunk, "key": updated_key}),
        )
        self.assertNotEqual(
            original_cache_key,
            transfer.model_cache_key({**chunk, "sha256": "0" * 64}),
        )
        with patch.object(transfer, "PROMPT_SHA256", "1" * 64):
            self.assertNotEqual(original_cache_key, transfer.model_cache_key(chunk))
        with patch.dict(os.environ, {"MODEL_ID": "different-model"}):
            self.assertNotEqual(original_cache_key, transfer.model_cache_key(chunk))

    def test_manual_transfer_resumes_and_verification_reports_missing_chunks(self):
        self.analyzed(self.chunks[0])
        result = transfer.verify_handler({"source_key": self.source_key}, None)
        self.assertEqual((result["status"], result["missing"]), ("incomplete", 2))
        self.assertNotIn(("analyzed", self.manifest_key), self.s3.objects)
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.assertEqual(result["queued"], 2)
        for chunk in self.chunks[1:]:
            self.analyzed(chunk)
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.assertEqual(result["queued"], 0)
        self.assertEqual(len(self.sqs.messages["verify"]), 1)
        self.assertEqual(transfer.verify_handler({"source_key": self.source_key}, None)["status"],
                         "verified")

    def test_superseded_manifest_is_skipped(self):
        old = self.s3.objects[("staging", self.manifest_key)]["version"]
        self.publish_manifest()
        [result] = transfer.transfer_handler(self.manifest_event(old), None)
        self.assertEqual(result["status"], "superseded")
        self.assertEqual(self.sqs.messages, {})
        self.assertEqual(transfer.verify(self.manifest_key, old)["status"], "superseded")

    def test_incomplete_or_invalid_model_output_is_not_saved(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["analyze"][0]
        for response, error in (
            ({"stopReason": "max_tokens", "output": {"message": {"content": []}}}, "max_tokens"),
            ({"stopReason": "end_turn",
              "output": {"message": {"content": [{"text": "## Heading\n\ntext"}]}}}, "H1/H2"),
            ({"stopReason": "end_turn",
              "output": {"message": {"content": [{"text": "Here are the notes:\n\n### T\n\nx"}]}}},
             "topic heading"),
        ):
            self.bedrock.response = response
            with self.assertRaisesRegex(ValueError, error):
                transfer.analyze(message)
        self.assertNotIn(("analyzed", message["chunk"]["key"]), self.s3.objects)

    def test_oversized_chunk_is_rejected(self):
        body = b"x" * (transfer.MAX_CHUNK_BYTES + 1)
        digest = hashlib.sha256(body).hexdigest()
        key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-000004-{digest}.md"
        version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
        self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["analyze"][-1]
        event = self.sqs_event(message)
        event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "3"}
        with patch.dict(os.environ, {
            "FAILURE_LIMIT": "3", "DEAD_LETTER_QUEUE_URL": "dlq",
        }):
            with self.assertLogs(transfer.logger, "ERROR"):
                result = transfer.analyze_handler(event, None)
        self.assertEqual(result, {"batchItemFailures": []})
        self.assertEqual(self.sqs.messages["dlq"], [message])
        self.assertEqual(self.bedrock.calls, [])

    def test_abandoned_chunk_moves_to_dead_letter_queue_and_is_reported(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        first, *rest = self.sqs.messages["analyze"]
        for number, message in enumerate(rest):
            transfer.analyze_handler(self.sqs_event(message, number), None)
        self.assertNotIn("verify", self.sqs.messages)
        self.bedrock.response = {"stopReason": "max_tokens", "output": {"message": {"content": []}}}
        event = self.sqs_event(first)
        with patch.dict(os.environ, {"FAILURE_LIMIT": "3", "DEAD_LETTER_QUEUE_URL": "dlq"}):
            event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "2"}
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(
                    transfer.analyze_handler(event, None),
                    {"batchItemFailures": [{"itemIdentifier": "0"}]},
                )
            self.assertEqual(self.sqs.visibility[-1]["VisibilityTimeout"], 60)
            self.assertNotIn("dlq", self.sqs.messages)
            event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "3"}
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(transfer.analyze_handler(event, None), {"batchItemFailures": []})
        self.assertEqual(self.sqs.messages["dlq"], [first])
        with self.assertLogs(transfer.logger, "ERROR") as logs:
            result = transfer.verify_handler({"source_key": self.source_key}, None)
        self.assertEqual((result["status"], result["missing_keys"]),
                         ("incomplete", [first["chunk"]["key"]]))
        self.assertIn("AnalysisIncomplete", logs.output[0])
        self.assertEqual(len(self.sqs.messages["verify"]), 1)
        self.assertEqual(len([
            key for bucket, key in self.s3.objects
            if bucket == "batch" and key.startswith(f"recovery/{first['run']}/analysis-")
        ]), 1)

        self.sqs.messages["analyze"].clear()
        transfer.verify_queued({
            "manifest_key": first["manifest_key"],
            "manifest_version": first["manifest_version"],
        })
        self.assertEqual(len(self.sqs.messages["analyze"]), 1)
        recovered = self.sqs.messages["analyze"][0]
        self.assertEqual(recovered["chunk"], first["chunk"])

        self.bedrock.response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\\n\\nRecovered."}]}},
        }
        transfer.analyze(recovered)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

    def test_throttling_defers_message(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        self.bedrock.response = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, "Converse",
        )
        result = transfer.analyze_handler(self.sqs_event(self.sqs.messages["analyze"][0], 7), None)
        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "7"}]})
        self.assertEqual(self.sqs.visibility[0]["VisibilityTimeout"], 60)
        event = self.sqs_event(self.sqs.messages["analyze"][0], 8)
        event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "60"}
        with patch.dict(os.environ, {"RETRY_LIMIT": "60", "DEAD_LETTER_QUEUE_URL": "dlq"}):
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(transfer.analyze_handler(event, None), {"batchItemFailures": []})
        self.assertEqual(len(self.sqs.messages["dlq"]), 1)

    def test_content_filtered_analysis_preserves_source_without_retry(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        self.bedrock.response = {
            "stopReason": "content_filtered", "output": {"message": {"content": []}},
        }
        message = self.sqs.messages["analyze"][0]
        result = transfer.analyze_handler(self.sqs_event(message), None)

        self.assertEqual(result, {"batchItemFailures": []})
        output = self.s3.objects[("analyzed", message["chunk"]["key"])]
        source = self.s3.objects[("staging", message["chunk"]["key"])]["body"]
        self.assertEqual(output["body"], source + b"\n")
        self.assertEqual(output["metadata"]["content-filtered"], "true")
        self.assertEqual(len(self.bedrock.calls), 1)

    def test_known_filtered_chunk_can_be_recovered_without_model_call(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = {**self.sqs.messages["analyze"][0], "content_filter_retry": True}
        transfer.analyze(message)

        output = self.s3.objects[("analyzed", message["chunk"]["key"])]
        source = self.s3.objects[("staging", message["chunk"]["key"])]["body"]
        self.assertEqual(output["body"], source + b"\n")
        self.assertEqual(output["metadata"]["content-filtered"], "true")
        self.assertEqual(self.bedrock.calls, [])

    def test_content_filtered_batch_record_preserves_source(self):
        self.populate_chunks(100)
        self.publish_manifest()
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)

        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        successful = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nDetail."}]}},
        }
        filtered = {
            "stopReason": "content_filtered",
            "output": {"message": {"content": []}},
            "usage": {"inputTokens": 10, "outputTokens": 0},
        }
        records = [
            json.dumps({
                "recordId": str(index),
                "modelOutput": filtered if index == 0 else successful,
            })
            for index in range(100)
        ]
        self.s3.put_object(
            "batch", f"jobs/{job_id}/output/input.jsonl.out",
            "\n".join(records).encode(), "application/jsonl",
        )
        self.batch.status = "Completed"
        transfer.analyze_batch(message)

        self.assertNotIn("analyze", self.sqs.messages)
        self.assertEqual(self.dynamodb.items[(result["run"], "RUN")]["done"]["N"], "100")
        key = message["chunks"][0]["key"]
        output = self.s3.objects[("analyzed", key)]
        self.assertEqual(output["body"], self.s3.objects[("staging", key)]["body"] + b"\n")
        self.assertEqual(output["metadata"]["content-filtered"], "true")
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")
        manifest = json.loads(self.s3.objects[("analyzed", self.manifest_key)]["body"])
        filtered_chunk = next(c for c in manifest["chunks"] if c["key"] == key)
        self.assertTrue(filtered_chunk["content_filtered"])

    def test_completion_conflict_defers_analysis_without_abandoning_it(self):
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["analyze"][0]
        event = self.sqs_event(message)
        event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "3"}
        conflict = ClientError({
            "Error": {"Code": "TransactionCanceledException", "Message": "conflict"},
            "CancellationReasons": [{"Code": "None"}, {"Code": "TransactionConflict"}],
        }, "TransactWriteItems")
        with patch.dict(os.environ, {
            "FAILURE_LIMIT": "3", "RETRY_LIMIT": "60", "DEAD_LETTER_QUEUE_URL": "dlq",
        }):
            with patch.object(self.dynamodb, "transact_write_items", side_effect=conflict):
                self.assertEqual(transfer.analyze_handler(event, None),
                                 {"batchItemFailures": [{"itemIdentifier": "0"}]})
            self.assertNotIn("dlq", self.sqs.messages)
            self.assertEqual(self.sqs.visibility[-1]["VisibilityTimeout"], 60)
            self.assertEqual(transfer.analyze_handler(event, None), {"batchItemFailures": []})
        self.assertEqual(len(self.bedrock.calls), 1)
        self.assertEqual(self.dynamodb.items[(message["run"], "RUN")]["done"]["N"], "1")

    def test_completion_conflict_does_not_hide_other_transaction_failures(self):
        message = {"run": "run", "chunk": self.chunks[0]}
        error = ClientError({
            "Error": {"Code": "TransactionCanceledException", "Message": "invalid"},
            "CancellationReasons": [{"Code": "TransactionConflict"}, {"Code": "ValidationError"}],
        }, "TransactWriteItems")
        with patch.object(self.dynamodb, "transact_write_items", side_effect=error):
            with self.assertRaises(ClientError):
                transfer.complete(message)

    def populate_chunks(self, count):
        for number in range(len(self.chunks) + 1, count + 1):
            body = f"> Source: {self.source_key}\n\n## Topic {number}\n\nText.".encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})

    def test_batch_and_flex_routing_boundaries(self):
        self.populate_chunks(250)
        all_chunks = self.chunks[:]
        for count in (99, 100, 101, 200, 250):
            with self.subTest(count=count):
                self.chunks = all_chunks[:count]
                self.publish_manifest()
                self.sqs.messages.clear()
                result = transfer.transfer_handler({"source_key": self.source_key}, None)
                self.assertEqual(result["batch"], count // 100 * 100)
                self.assertEqual(result["flex"], count % 100)
                self.assertEqual(len(self.sqs.messages.get("batch-queue", [])), count // 100)
                self.assertEqual(len(self.sqs.messages.get("analyze", [])), count % 100)

    def test_batch_routing_excludes_current_analyses(self):
        self.populate_chunks(101)
        self.analyzed(self.chunks[0])
        self.analyzed(self.chunks[1])
        self.publish_manifest()
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.assertEqual((result["batch"], result["flex"], result["skipped"]), (0, 99, 2))
        self.assertNotIn("batch-queue", self.sqs.messages)

    def test_batch_does_not_start_when_tracking_is_about_to_expire(self):
        self.populate_chunks(100)
        self.publish_manifest()
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        self.dynamodb.items[(result["run"], "RUN")]["expires"] = {"N": "0"}
        with self.assertRaisesRegex(RuntimeError, "expires too soon"):
            transfer.analyze_batch(message)
        self.assertEqual(self.batch.calls, [])

    def test_batch_omits_contents_only_source(self):
        self.populate_chunks(100)
        chunk = self.chunks[0]
        source = ("> Source: example.pdf\n\n# Manual (continued)\n"
                  "One ........ 1\nTwo ........ 2\nThree ........ 3\n").encode()
        chunk["version_id"] = self.s3.put_object(
            "staging", chunk["key"], source, "text/markdown",
        )["VersionId"]
        chunk["sha256"] = hashlib.sha256(source).hexdigest()
        self.publish_manifest()
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nInvented detail."}]}},
        }
        records = [json.dumps({"recordId": str(i), "modelOutput": response})
                   for i in range(100)]
        self.s3.put_object("batch", f"jobs/{job_id}/output/input.jsonl.out",
                           "\n".join(records).encode(), "application/jsonl")
        self.batch.status = "Completed"
        transfer.analyze_batch(message)
        output = self.s3.objects[("analyzed", chunk["key"])]["body"].decode()
        self.assertIn(transfer.NO_CONTENT, output)
        self.assertNotIn("Invented detail", output)

    def test_completed_manifest_can_be_verified_after_tracking_expires(self):
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        for chunk in self.chunks:
            self.analyzed(chunk)
        del self.dynamodb.items[(result["run"], "RUN")]
        with patch.object(transfer.time, "time", return_value=10**11):
            resumed = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.assertEqual(resumed["queued"], 0)
        self.assertEqual(len(self.sqs.messages["verify"]), 1)

    def test_batch_recovery_uses_new_job_and_never_flex(self):
        self.populate_chunks(100)
        self.publish_manifest()
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        call = self.batch.calls[0]
        self.assertEqual(call["modelId"], MODEL)
        self.assertEqual(call["modelInvocationType"], "Converse")
        input_key = call["inputDataConfig"]["s3InputDataConfig"]["s3Uri"].split("batch/", 1)[1]
        first = json.loads(self.s3.objects[("batch", input_key)]["body"].splitlines()[0])
        self.assertEqual(first["modelInput"]["system"], [{"text": transfer.SYSTEM_PROMPT}])
        self.assertEqual(first["modelInput"]["additionalModelRequestFields"],
                         {"reasoningConfig": {"type": "disabled"}})
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        records = [json.dumps({"recordId": str(i), "error": {"message": "failed"}})
                   for i in reversed(range(100))]
        self.s3.put_object("batch", f"jobs/{job_id}/output/input.jsonl.out",
                           "\n".join(records).encode(), "application/jsonl")
        self.batch.status = "Failed"
        with self.assertLogs(transfer.logger, "ERROR"):
            transfer.analyze_batch(message)
        self.assertEqual(self.dynamodb.items[(result["run"], "RUN")]["done"]["N"], "100")
        with self.assertLogs(transfer.logger, "ERROR"):
            self.assertEqual(transfer.verify(self.manifest_key)["missing"], 100)
        retry = transfer.transfer_handler({"retry_batch": self.source_key, "attempt": 1}, None)
        self.assertEqual(retry, {"queued": 100, "batch": 100, "flex": 0, "attempt": 1})
        retry_message = self.sqs.messages["batch-queue"][-1]
        self.assertNotEqual(message["offset"], retry_message["offset"])
        self.assertNotIn("analyze", self.sqs.messages)
        transfer.transfer_handler({"retry_batch": self.source_key, "attempt": 1}, None)
        self.assertEqual(self.sqs.messages["batch-queue"][-1], retry_message)
        self.batch.status = "InProgress"
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(retry_message)
        self.assertNotEqual(self.batch.calls[-1]["clientRequestToken"], call["clientRequestToken"])
        retry_id = hashlib.sha256(
            f"{retry_message['run']}\n{retry_message['offset']}".encode()
        ).hexdigest()
        response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nDetail."}]}},
        }
        records = [json.dumps({"recordId": str(i), "modelOutput": response})
                   for i in reversed(range(100))]
        self.s3.put_object("batch", f"jobs/{retry_id}/output/input.jsonl.out",
                           "\n".join(records).encode(), "application/jsonl")
        self.batch.status = "Completed"
        transfer.analyze_batch(retry_message)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

    def test_partial_batch_failure_automatically_retries_with_flex(self):
        self.populate_chunks(100)
        self.publish_manifest()
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nDetail."}]}},
        }
        records = [json.dumps({"recordId": str(i), "modelOutput": response}) for i in range(99)]
        self.s3.put_object("batch", f"jobs/{job_id}/output/input.jsonl.out",
                           "\n".join(records).encode(), "application/jsonl")
        self.batch.status = "PartiallyCompleted"
        with self.assertLogs(transfer.logger, "ERROR"):
            transfer.analyze_batch(message)
        verify_message = self.sqs.messages["verify"][0]
        with self.assertLogs(transfer.logger, "ERROR"):
            transfer.verify_handler(self.sqs_event(verify_message), None)
            transfer.verify_handler(self.sqs_event(verify_message), None)
        self.assertEqual(len(self.sqs.messages["analyze"]), 1)
        self.assertEqual(self.sqs.messages["analyze"][0]["chunk"], self.chunks[99])
        transfer.analyze_handler(self.sqs_event(self.sqs.messages["analyze"][0]), None)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

    def test_batch_recovery_routes_full_groups_and_remainder(self):
        self.populate_chunks(101)
        self.publish_manifest()
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.sqs.messages.clear()
        self.s3.put_object(
            "batch", f"recovery/{result['run']}/job.json", json.dumps(self.chunks).encode(),
            "application/json",
        )
        retry = transfer.retry_failed(self.source_key, 1)
        self.assertEqual(retry, {"queued": 101, "batch": 100, "flex": 1, "attempt": 1})
        self.assertEqual(len(self.sqs.messages["batch-queue"][0]["chunks"]), 100)
        self.assertEqual(len(self.sqs.messages["analyze"]), 1)

    def test_automatic_recovery_retries_failed_queue_send(self):
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.sqs.messages.clear()
        self.s3.put_object(
            "batch", f"recovery/{result['run']}/job.json", json.dumps(self.chunks).encode(),
            "application/json",
        )
        with patch.object(self.sqs, "send_message_batch",
                          return_value={"Failed": [{"Id": "0", "Message": "unavailable"}]}):
            with self.assertRaisesRegex(RuntimeError, "Failed to queue Flex recovery"):
                transfer.retry_failed(self.source_key, 1, automatic=True)
        self.assertNotIn((result["run"], "AUTO_RECOVERY"), self.dynamodb.items)
        self.assertEqual(transfer.retry_failed(self.source_key, 1, automatic=True)["flex"], 3)
        self.assertEqual(transfer.retry_failed(self.source_key, 1, automatic=True)["status"],
                         "already_queued")

    def test_automatic_recovery_skips_superseded_manifest(self):
        result = transfer.transfer_handler({"source_key": self.source_key}, None)
        self.sqs.messages.clear()
        self.publish_manifest()
        self.assertEqual(
            transfer.retry_failed(self.source_key, 1, manifest_version=result["manifest_version"],
                                  automatic=True)["status"],
            "superseded",
        )
        self.assertEqual(self.sqs.messages, {})

    def test_batch_polling_does_not_count_as_failure(self):
        self.populate_chunks(100)
        self.publish_manifest()
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        event = self.sqs_event(message)
        event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "20"}
        with patch.dict(os.environ, {
            "FAILURE_LIMIT": "3", "RETRY_VISIBILITY": "300", "DEAD_LETTER_QUEUE_URL": "dlq",
        }):
            self.assertEqual(transfer.batch_handler(event, None),
                             {"batchItemFailures": [{"itemIdentifier": "0"}]})
            self.batch.error = ClientError(
                {"Error": {"Code": "ServiceQuotaExceededException", "Message": "busy"}}, "GetJob",
            )
            self.assertEqual(transfer.batch_handler(event, None),
                             {"batchItemFailures": [{"itemIdentifier": "0"}]})
            self.batch.error = ClientError(
                {"Error": {"Code": "AccessDeniedException", "Message": "denied"}}, "GetJob",
            )
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(
                    transfer.batch_handler(event, None),
                    {"batchItemFailures": [{"itemIdentifier": "0"}]},
                )
            self.assertEqual(self.sqs.visibility[-1]["VisibilityTimeout"], 300)
            self.assertNotIn("dlq", self.sqs.messages)
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(
                    transfer.batch_handler(event, None),
                    {"batchItemFailures": [{"itemIdentifier": "0"}]},
                )
            with self.assertLogs(transfer.logger, "ERROR"):
                self.assertEqual(transfer.batch_handler(event, None), {"batchItemFailures": []})
            self.assertEqual(self.sqs.messages["dlq"], [message])
            self.assertEqual(transfer.retry_failed(self.source_key, 1)["queued"], 100)

    def test_completion_conflict_defers_batch_without_counting_a_failure(self):
        self.populate_chunks(100)
        self.publish_manifest()
        transfer.transfer_handler({"source_key": self.source_key}, None)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": "### Topic\n\nDetail."}]}},
        }
        records = [json.dumps({"recordId": str(i), "modelOutput": response}) for i in range(100)]
        self.s3.put_object("batch", f"jobs/{job_id}/output/input.jsonl.out",
                           "\n".join(records).encode(), "application/jsonl")
        self.batch.status = "Completed"
        event = self.sqs_event(message)
        event["Records"][0]["attributes"] = {"ApproximateReceiveCount": "20"}
        conflict = ClientError({
            "Error": {"Code": "TransactionCanceledException", "Message": "conflict"},
            "CancellationReasons": [{"Code": "None"}, {"Code": "TransactionConflict"}],
        }, "TransactWriteItems")
        original_transaction = self.dynamodb.transact_write_items
        conflicts = iter((False, False, True))

        def transact(**kwargs):
            if next(conflicts, False):
                raise conflict
            return original_transaction(**kwargs)

        with patch.dict(os.environ, {
            "FAILURE_LIMIT": "3", "RETRY_VISIBILITY": "300", "DEAD_LETTER_QUEUE_URL": "dlq",
        }):
            with patch.object(self.dynamodb, "transact_write_items", side_effect=transact):
                self.assertEqual(transfer.batch_handler(event, None),
                                 {"batchItemFailures": [{"itemIdentifier": "0"}]})
            self.assertNotIn((message["run"], f"FAILURES#{job_id}"), self.dynamodb.items)
            self.assertNotIn("dlq", self.sqs.messages)
            self.assertEqual(self.sqs.visibility[-1]["VisibilityTimeout"], 300)
            self.assertEqual(self.dynamodb.items[(message["run"], "RUN")]["done"]["N"], "2")
            self.assertEqual(transfer.batch_handler(event, None), {"batchItemFailures": []})
        self.assertEqual(self.dynamodb.items[(message["run"], "RUN")]["done"]["N"], "100")
        self.assertEqual(len(self.sqs.messages["verify"]), 1)


class TransferStackTest(unittest.TestCase):
    def test_transfer_resources(self):
        app = App()
        coordination = AlexandriaCoordinationStack(app, "Coordination")
        stack = AlexandriaTransferStack(
            app, "Transfer", staging_bucket_name="staging",
            coordination_table=coordination.table, coordination_layer=coordination.layer,
        )
        template = Template.from_stack(stack)
        for handler in ("transfer_handler", "analyze_handler", "batch_handler", "verify_handler"):
            template.has_resource_properties("AWS::Lambda::Function", {
                "Handler": f"transfer.{handler}", "Runtime": "python3.15",
            })
        resources = template.to_json()["Resources"]
        verify_policy = next(value for key, value in resources.items()
                             if key.startswith("VerifyFunctionServiceRoleDefaultPolicy"))
        verify_statements = verify_policy["Properties"]["PolicyDocument"]["Statement"]
        analyze_policy = next(value for key, value in resources.items()
                              if key.startswith("AnalyzeFunctionServiceRoleDefaultPolicy"))
        analyze_statements = analyze_policy["Properties"]["PolicyDocument"]["Statement"]
        self.assertTrue(any(
            "s3:PutObject" in statement.get("Action", [])
            and "recovery/*" in json.dumps(statement.get("Resource", ""))
            for statement in analyze_statements
        ))
        for action, resource in (("dynamodb:PutItem", "Tracking"),
                                 ("s3:GetObject*", "Batch"),
                                 ("sqs:SendMessage", "AnalyzeQueue"),
                                 ("sqs:SendMessage", "BatchQueue")):
            self.assertTrue(any(
                action in statement.get("Action", [])
                and resource in json.dumps(statement.get("Resource", ""))
                for statement in verify_statements
            ), (action, resource))
        for prefix in ("TransferFunctionServiceRoleDefaultPolicy", "AnalyzeFunctionServiceRoleDefaultPolicy"):
            policy = next(value for key, value in resources.items() if key.startswith(prefix))
            statements = policy["Properties"]["PolicyDocument"]["Statement"]
            self.assertTrue(any(
                "dynamodb:PutItem" in statement.get("Action", [])
                and "dynamodb:DeleteItem" in statement.get("Action", [])
                and "Coordination:ExportsOutput" in json.dumps(statement.get("Resource", ""))
                for statement in statements
            ))
        template.has_resource_properties("AWS::S3::Bucket", {
            "VersioningConfiguration": {"Status": "Enabled"},
            "LifecycleConfiguration": {"Rules": [
                {"Status": "Enabled", "NoncurrentVersionExpiration": {"NoncurrentDays": 7}},
                {"Status": "Enabled", "ExpirationInDays": 365, "Prefix": "cache/"},
            ]},
        })
        batch_bucket = next(
            value for key, value in resources.items()
            if key.startswith("Batch") and value["Type"] == "AWS::S3::Bucket"
        )
        self.assertEqual(batch_bucket["Properties"]["LifecycleConfiguration"], {
            "Rules": [{"Status": "Enabled", "ExpirationInDays": 60}],
        })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "transfer.analyze_handler",
            "Environment": {"Variables": Match.object_like({
                "MODEL_ID": MODEL, "MAX_OUTPUT_TOKENS": "32000",
            })},
        })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "transfer.batch_handler",
            "Environment": {"Variables": Match.object_like({"MODEL_ID": MODEL})},
        })
        template.has_resource_properties("AWS::Lambda::EventSourceMapping", {
            "ScalingConfig": {"MaximumConcurrency": 50},
        })
        template.has_resource_properties("AWS::Lambda::EventSourceMapping", {
            "ScalingConfig": {"MaximumConcurrency": 2},
        })
        template.has_resource_properties("AWS::IAM::Policy", {
            "PolicyDocument": {"Statement": Match.array_with([Match.object_like({
                "Action": "bedrock:CreateModelInvocationJob",
            }), Match.object_like({
                "Action": "iam:PassRole",
                "Condition": {"StringEquals": {"iam:PassedToService": "bedrock.amazonaws.com"}},
            })])},
        })
        template.has_resource_properties("AWS::IAM::Policy", {
            "PolicyDocument": {"Statement": Match.array_with([Match.object_like({
                "Action": "bedrock:InvokeModel",
                "Resource": Match.array_with([
                    Match.object_like({"Fn::Join": Match.array_with([Match.array_with([
                        ":inference-profile/global.amazon.nova-2-lite-v1:0",
                    ])])}),
                    Match.object_like({"Fn::Join": ["", [
                        "arn:", {"Ref": "AWS::Partition"},
                        ":bedrock:::foundation-model/amazon.nova-2-lite-v1:0",
                    ]]}),
                ]),
            })])},
        })
        template.has_resource_properties("Custom::S3BucketNotifications", {
            "NotificationConfiguration": {"QueueConfigurations": [Match.object_like({
                "Events": ["s3:ObjectCreated:*"],
                "Filter": {"Key": {"FilterRules": [{"Name": "suffix", "Value": "__manifest.json"}]}},
            })]},
        })
