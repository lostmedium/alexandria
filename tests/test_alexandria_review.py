import hashlib
import json
import os
import unittest
from unittest.mock import patch

from aws_cdk import App
from aws_cdk.assertions import Match, Template

from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_review import AlexandriaReviewStack
from review import review
from test_alexandria_output import output
import test_alexandria_transfer as transfer_tests


transfer = transfer_tests.transfer


class ReviewTest(unittest.TestCase):
    setUp = transfer_tests.TransferTest.setUp
    publish_manifest = transfer_tests.TransferTest.publish_manifest
    analyzed = transfer_tests.TransferTest.analyzed

    def enable_review(self):
        for chunk in self.chunks:
            self.analyzed(chunk)
        transfer.verify(self.manifest_key)
        self.analyzed_version = self.s3.objects[("analyzed", self.manifest_key)]["version"]
        self.dynamodb.items[("PDF#", f"PDF#{self.source_key}")] = {
            "pk": {"S": "PDF#"}, "sk": {"S": f"PDF#{self.source_key}"},
            "name": {"S": "Example service"},
        }
        for attribute, value in (
            ("review_stage", review), ("SYSTEM_PROMPT", review.SYSTEM_PROMPT),
            ("PROMPT_SHA256", hashlib.sha256(review.SYSTEM_PROMPT.encode()).hexdigest()),
        ):
            change = patch.object(transfer, attribute, value)
            change.start()
            self.addCleanup(change.stop)
        environment = patch.dict(os.environ, {
            "STAGING_BUCKET": "analyzed", "SOURCE_STAGING_BUCKET": "staging",
            "ANALYZED_BUCKET": "reviewed", "PDF_TABLE": "pdf",
        })
        environment.start()
        self.addCleanup(environment.stop)
        self.sqs.messages.clear()

    def response(self, markdown="### Topic\n\nReviewed detail.", issues=None):
        return {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{
                "text": (
                    f"<<<MARKDOWN>>>\n{markdown}\n<<<ISSUES>>>\n"
                    f"{chr(10).join(issues) if issues else 'NONE'}\n<<<END>>>"
                ),
            }]}},
        }

    def replace_first_draft(self):
        draft = "### First\n\nFirst draft.\n\n### Second\n\nSecond draft.\n"
        version = self.s3.put_object(
            "analyzed", self.chunks[0]["key"], draft.encode(), "text/markdown",
        )["VersionId"]
        manifest = json.loads(self.s3.objects[("analyzed", self.manifest_key)]["body"])
        manifest["chunks"][0]["version_id"] = version
        manifest["chunks"][0]["sha256"] = hashlib.sha256(draft.encode()).hexdigest()
        self.s3.put_object(
            "analyzed", self.manifest_key, json.dumps(manifest).encode(), "application/json",
        )
        return draft

    def test_review_and_assemble_only_after_all_chunks_complete(self):
        self.enable_review()
        result = transfer.transfer(self.manifest_key)
        messages = self.sqs.messages["analyze"]
        self.assertEqual((result["batch"], result["flex"]), (0, 3))
        self.bedrock.response = self.response(issues=["Check an unclear source."])
        transfer.analyze(messages[0])
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "incomplete")
        for message in reversed(messages[1:]):
            transfer.analyze(message)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")
        request = self.bedrock.calls[0]
        self.assertEqual(request["additionalModelRequestFields"]["reasoningConfig"], {
            "type": "enabled", "maxReasoningEffort": "medium",
        })
        text = request["messages"][0]["content"][0]["text"]
        self.assertIn("<source>", text)
        self.assertIn("<draft>", text)
        manifest = json.loads(self.s3.objects[("reviewed", self.manifest_key)]["body"])
        self.assertEqual(manifest["chapter_title"], "Example service")
        self.assertEqual(manifest["analyzed_manifest_version"], self.analyzed_version)
        report = manifest["chunks"][0]
        self.assertEqual(
            json.loads(self.s3.objects[("reviewed", report["report_key"])]["body"])["issues"],
            [{"description": "Check an unclear source.", "quote": ""}],
        )
        with patch.object(output, "s3", self.s3), \
                patch.object(output, "coordination", self.coordination), \
                patch.dict(os.environ, {
                    "REVIEWED_BUCKET": "reviewed", "ANALYZED_BUCKET": "analyzed",
                    "STAGING_BUCKET": "staging", "OUTPUT_BUCKET": "output",
                }):
            output.assemble(self.manifest_key)
        chapter = self.s3.objects[("output", self.source_key + ".md")]["body"].decode()
        self.assertTrue(chapter.startswith("## Example service\n\n"))
        self.assertEqual(chapter.count("Reviewed detail."), 3)

    def test_superseded_source_is_skipped(self):
        self.enable_review()
        self.s3.put_object("staging", self.manifest_key, b"{}", "application/json")
        self.assertEqual(transfer.transfer(self.manifest_key)["status"], "superseded")

    def test_missing_title_is_not_silently_defaulted(self):
        self.enable_review()
        del self.dynamodb.items[("PDF#", f"PDF#{self.source_key}")]
        with self.assertRaisesRegex(ValueError, "no valid name"):
            transfer.transfer(self.manifest_key)

    def test_invalid_review_is_not_published(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = self.response(markdown="### Topic\n\n```json\n{")
        with self.assertRaisesRegex(ValueError, "unclosed code fence"):
            transfer.analyze(message)
        self.assertNotIn(("reviewed", message["chunk"]["key"]), self.s3.objects)

    def test_review_preserves_backslashes_and_rejects_missing_markers(self):
        markdown = "### Path\n\nUse `C:\\new\\file`."
        self.assertEqual(review.parse_response(self.response(markdown))["markdown"], markdown)
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = markdown
        with self.assertRaisesRegex(ValueError, "markers"):
            review.parse_response(response)

    def test_review_accepts_missing_or_partial_end_marker(self):
        response = self.response(issues=["Check this."])
        block = response["output"]["message"]["content"][0]
        for suffix in ("", ">>>", "<<<END>>>"):
            block["text"] = "<<<MARKDOWN>>>\n### Text\n<<<ISSUES>>>\nCheck this."
            if suffix:
                block["text"] += "\n" + suffix
            self.assertEqual(review.parse_response(response)["issues"],
                             [{"description": "Check this.", "quote": ""}])

    def test_issue_quotes_are_parsed(self):
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nA unique sentence.\n<<<ISSUES>>>\n"
            "<<<ISSUE>>>\nCheck the condition.\n<<<QUOTE>>>\nA unique sentence.\n"
            "<<<END ISSUE>>>\n<<<END>>>"
        )
        self.assertEqual(review.parse_response(response)["issues"], [
            {"description": "Check the condition.", "quote": "A unique sentence."},
        ])

    def test_truncated_review_splits_and_caches_subreviews(self):
        self.enable_review()
        draft = self.replace_first_draft()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        truncated = {"stopReason": "max_tokens", "output": {"message": {"content": []}}}
        with patch.object(self.bedrock, "converse", side_effect=[
            truncated, self.response(markdown="### First\n\nFirst result."),
            self.response(markdown="### Second\n\nSecond result."),
        ]) as converse:
            transfer.analyze(message)
        self.assertEqual(converse.call_count, 3)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        self.assertIn(b"First result.\n\n### Second", item["body"])
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn("split", report["issues"][-1]["description"])
        with patch.object(self.bedrock, "converse", side_effect=AssertionError("not cached")):
            result = transfer.split_review(message["chunk"], draft, force_split=True)
        self.assertIn("Second result.", result["markdown"])

    def test_split_draft_does_not_break_code_fences(self):
        text = "Before\n\n```json\n{\n  \"key\": true\n}\n```\n\nAfter\n"
        left, right = review.split_draft(text)
        self.assertEqual(left + right, text)
        self.assertNotEqual(left.count("```"), 1)

    def test_split_draft_does_not_break_table_without_leading_pipes(self):
        text = "Before\n\nName | Value\n--- | ---\nA | B\nC | D\n\nAfter\n"
        left, right = review.split_draft(text)
        self.assertEqual(left + right, text)
        self.assertTrue("Name | Value" not in left or "C | D" in left)

    def test_unsplittable_draft_fails_explicitly(self):
        with self.assertRaisesRegex(ValueError, "cannot be split safely"):
            review.split_draft("```\nlong code\n```\n")

    def test_review_normalizes_headings_outside_code_fences(self):
        markdown = "# First\n## Second\n```\n# script\n```\nTitle\n=====\n"
        self.assertEqual(
            review.normalize_headings(markdown),
            "### First\n#### Second\n```\n# script\n```\n### Title\n",
        )

    def test_batch_and_flex_are_routed_per_pdf(self):
        for number in range(4, 102):
            body = f"Source {number}".encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        self.enable_review()
        self.replace_first_draft()
        result = transfer.transfer(self.manifest_key)
        self.assertEqual((result["batch"], result["flex"]), (100, 1))
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(self.sqs.messages["batch-queue"][0])
        job = self.batch.calls[0]
        input_key = job["inputDataConfig"]["s3InputDataConfig"]["s3Uri"].split("batch/", 1)[1]
        record = json.loads(self.s3.objects[("batch", input_key)]["body"].splitlines()[0])
        self.assertEqual(record["modelInput"]["additionalModelRequestFields"]["reasoningConfig"], {
            "type": "enabled", "maxReasoningEffort": "medium",
        })
        message = self.sqs.messages["batch-queue"][0]
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        records = []
        for i in reversed(range(100)):
            record = {"recordId": str(i), "modelOutput": self.response()}
            if i == 0:
                record["modelOutput"] = {"stopReason": "max_tokens"}
            elif i == 1:
                del record["modelOutput"]
            records.append(json.dumps(record))
        self.s3.put_object(
            "batch", f"jobs/{job_id}/output/input.jsonl.out",
            "\n".join(records).encode(), "application/jsonl",
        )
        self.batch.status = "Completed"
        transfer.analyze_batch(message)
        self.assertEqual(transfer.verify(self.manifest_key)["missing"], 3)
        self.assertTrue(self.sqs.messages["analyze"][1]["split_review"])
        transfer.retry_failed(self.source_key, 1)
        self.bedrock.response = self.response()
        transfer.analyze(self.sqs.messages["analyze"][0])
        transfer.analyze(self.sqs.messages["analyze"][1])
        transfer.analyze(self.sqs.messages["analyze"][2])
        self.assertEqual(transfer.verify(self.manifest_key)["chunks"], 101)


class ReviewStackTest(unittest.TestCase):
    def test_review_uses_separate_bucket_and_review_mode(self):
        app = App()
        coordination = AlexandriaCoordinationStack(app, "Coordination")
        stack = AlexandriaReviewStack(
            app, "Review", analyzed_bucket_name="analyzed", staging_bucket_name="staging",
            coordination_table=coordination.table, coordination_layer=coordination.layer,
        )
        template = Template.from_stack(stack)
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "transfer.transfer.batch_handler",
            "Environment": {"Variables": Match.object_like({
                "REVIEW_MODE": "1", "SOURCE_STAGING_BUCKET": "staging", "PDF_TABLE": "pdf",
                "MAX_OUTPUT_TOKENS": "64000",
            })},
        })
