import hashlib
import json
import os
import unittest
from unittest.mock import patch

from aws_cdk import App
from aws_cdk.assertions import Match, Template
from botocore.exceptions import ClientError

from alexandria.alexandria_coordination import AlexandriaCoordinationStack
from alexandria.alexandria_review import AlexandriaReviewStack
from review import review
from test_alexandria_output import output
import test_alexandria_transfer as transfer_tests


transfer = transfer_tests.transfer

CONTENTS_SOURCE = """> Source: example.pdf
> Document: **Example Service**
> Chunk 3 of 11

# **Example Service** (continued)

### **Table of Contents**

**Introduction ..................................................** **1**
Configuration ....................................................... 2
**Security ......................................................... 3**
iii
<u>Example Service</u> <u>User Guide</u>
"""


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
            ("PROMPT_SHA256", hashlib.sha256(
                (review.SYSTEM_PROMPT + "\n" + review.ISSUE_CHECK_PROMPT).encode()
            ).hexdigest()),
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
            "usage": {"inputTokens": 10, "outputTokens": 5, "totalTokens": 15},
        }

    def test_batch_reasoning_block_with_null_text_is_ignored(self):
        response = self.response()
        response["output"]["message"]["content"].insert(
            0, {"text": None, "reasoningContent": {"reasoningText": {"text": "Thinking"}}},
        )
        self.assertEqual(review.parse_response(response)["markdown"], "### Topic\n\nReviewed detail.")

        response["output"]["message"]["content"][1]["text"] = (
            '[{"id": 1, "verdict": "unresolved", "evidence": ""}]'
        )
        issues = [{"description": "Check the detail.", "quote": ""}]
        self.assertEqual(review.parse_issue_check(response, "### Topic", issues), (issues, []))

    def test_exact_review_cache_hit_skips_review_and_issue_check(self):
        self.enable_review()
        manifest, _ = transfer.current_manifest(self.manifest_key)
        chunk = manifest["chunks"][0]
        transfer.write_model_cache(chunk, {
            "markdown": "### Topic\n\nPreviously reviewed detail.",
            "issues": [{"description": "Check the source note.", "quote": "source text"}],
            "resolved_issues": [{
                "issue": {"description": "Corrected detail.", "quote": "old wording"},
                "evidence": "Previously reviewed detail.",
            }],
        })

        result = transfer.transfer_handler({"source_key": self.source_key}, None)

        self.assertEqual(result["cache_candidates"], 1)
        message = next(
            item for item in self.sqs.messages["analyze"] if item.get("cache_hit")
        )
        transfer.analyze_handler(transfer_tests.TransferTest.sqs_event(message), None)

        self.assertEqual(self.bedrock.calls, [])
        output = self.s3.objects[("reviewed", chunk["key"])]
        self.assertEqual(
            output["body"].decode(),
            "### Topic\n\nPreviously reviewed detail.\n",
        )
        self.assertIn("report-key", output["metadata"])
        report = self.s3.objects[("reviewed", output["metadata"]["report-key"])]["body"]
        report = json.loads(report)
        self.assertEqual(len(report["issues"]), 1)
        self.assertEqual(len(report["resolved_issues"]), 1)

    def replace_first_draft(self, draft=None, *, content_filtered=False):
        draft = draft or "### First\n\nFirst draft.\n\n### Second\n\nSecond draft.\n"
        version = self.s3.put_object(
            "analyzed", self.chunks[0]["key"], draft.encode(), "text/markdown",
        )["VersionId"]
        manifest = json.loads(self.s3.objects[("analyzed", self.manifest_key)]["body"])
        chunk = next(c for c in manifest["chunks"] if c["key"] == self.chunks[0]["key"])
        chunk["version_id"] = version
        chunk["sha256"] = hashlib.sha256(draft.encode()).hexdigest()
        if content_filtered:
            chunk["content_filtered"] = True
        self.s3.put_object(
            "analyzed", self.manifest_key, json.dumps(manifest).encode(), "application/json",
        )
        return draft

    def test_large_review_draft_is_allowed_but_source_limit_is_retained(self):
        self.enable_review()
        chunk = transfer.current_manifest(self.manifest_key)[0]["chunks"][0]
        draft = b"### Topic\n\n" + b"x" * (transfer.MAX_CHUNK_BYTES + 50000)
        chunk["version_id"] = self.s3.put_object(
            "analyzed", chunk["key"], draft, "text/markdown",
        )["VersionId"]
        chunk["sha256"] = hashlib.sha256(draft).hexdigest()

        raw, text, provenance = transfer.read_chunk(chunk)

        self.assertEqual(raw, draft)
        self.assertIn(draft.decode(), text)
        self.assertEqual(provenance, "")

        oversized_source = b"x" * (transfer.MAX_CHUNK_BYTES + 1)
        chunk["source_version_id"] = self.s3.put_object(
            "staging", chunk["key"], oversized_source, "text/markdown",
        )["VersionId"]
        chunk["original_sha256"] = hashlib.sha256(oversized_source).hexdigest()
        with self.assertRaisesRegex(ValueError, "Staged source is too large"):
            transfer.read_chunk(chunk)

    def test_filtered_draft_skips_bedrock_and_routes_through_review_warning(self):
        transfer_tests.TransferTest.populate_chunks(self, 100)
        self.publish_manifest()
        self.enable_review()
        self.replace_first_draft("source", content_filtered=True)

        result = transfer.transfer(self.manifest_key)

        self.assertEqual((result["batch"], result["flex"]), (0, 100))
        message = next(
            item for item in self.sqs.messages["analyze"]
            if item["chunk"]["key"] == self.chunks[0]["key"]
        )
        transfer.analyze(message)

        reviewed = self.s3.objects[("reviewed", message["chunk"]["key"])]
        reviewed_text = reviewed["body"].decode()
        report_key = reviewed["metadata"]["report-key"]
        report = json.loads(self.s3.objects[("reviewed", report_key)]["body"])
        self.assertEqual(self.bedrock.calls, [])
        source = self.s3.objects[("staging", message["chunk"]["key"])]["body"].decode()
        self.assertIn(source, reviewed_text)
        self.assertEqual(report["issues"], [transfer.CONTENT_FILTER_ISSUE])

    def test_filtered_source_reaches_output_with_warning_and_intact_fences(self):
        source = "> Source: guides/a.pdf\n\n# Original\n\n````json\n{\"example\": true}\n```"
        self.replace_source(0, source)
        self.enable_review()
        self.replace_first_draft(source, content_filtered=True)
        transfer.transfer(self.manifest_key)
        messages = self.sqs.messages["analyze"]
        first = next(m for m in messages if m["chunk"]["key"] == self.chunks[0]["key"])
        transfer.analyze(first)
        self.assertEqual(self.bedrock.calls, [])
        self.bedrock.response = self.response()
        for message in messages:
            if message is not first:
                transfer.analyze(message)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

        with patch.object(output, "s3", self.s3), \
                patch.object(output, "coordination", self.coordination), \
                patch.dict(os.environ, {
                    "REVIEWED_BUCKET": "reviewed", "ANALYZED_BUCKET": "analyzed",
                    "STAGING_BUCKET": "staging", "OUTPUT_BUCKET": "output",
                }):
            output.assemble(self.manifest_key)
        chapter = self.s3.objects[("output", self.source_key + ".md")]["body"].decode()
        self.assertIn(source, chapter)
        self.assertIn("`````text\n", chapter)
        self.assertIn("[!WARNING]", chapter)
        self.assertIn(transfer.CONTENT_FILTER_ISSUE["description"], chapter)

    def test_content_filtered_review_preserves_original_source(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = {
            "stopReason": "content_filtered", "output": {"message": {"content": []}},
        }
        transfer.analyze(message)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        source = self.s3.objects[("staging", message["chunk"]["key"])]["body"].decode()
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn(source, item["body"].decode())
        self.assertEqual(report["issues"], [transfer.CONTENT_FILTER_ISSUE])
        self.assertEqual(len(self.bedrock.calls), 1)

    def test_content_filtered_split_review_preserves_original_source(self):
        self.enable_review()
        self.replace_first_draft()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        truncated = {"stopReason": "max_tokens", "output": {"message": {"content": []}}}
        filtered = {"stopReason": "content_filtered", "output": {"message": {"content": []}}}
        with patch.object(self.bedrock, "converse", side_effect=[truncated, filtered]) as converse:
            transfer.analyze(message)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        source = self.s3.objects[("staging", message["chunk"]["key"])]["body"].decode()
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn(source, item["body"].decode())
        self.assertEqual(report["issues"], [transfer.CONTENT_FILTER_ISSUE])
        self.assertEqual(converse.call_count, 2)

    def test_content_filtered_batch_review_preserves_original_source(self):
        for number in range(4, 101):
            body = f"Source {number}".encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        filtered = {"stopReason": "content_filtered", "output": {"message": {"content": []}}}
        records = [
            json.dumps({"recordId": str(i), "modelOutput": filtered if i == 0 else self.response()})
            for i in range(100)
        ]
        self.s3.put_object(
            "batch", f"jobs/{job_id}/output/input.jsonl.out",
            "\n".join(records).encode(), "application/jsonl",
        )
        self.batch.status = "Completed"
        transfer.analyze_batch(message)
        key = message["chunks"][0]["key"]
        item = self.s3.objects[("reviewed", key)]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn(self.s3.objects[("staging", key)]["body"].decode(), item["body"].decode())
        self.assertEqual(report["issues"], [transfer.CONTENT_FILTER_ISSUE])
        self.assertEqual(self.bedrock.calls, [])
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

    def replace_source(self, index, text):
        chunk = self.chunks[index]
        body = text.encode()
        chunk["version_id"] = self.s3.put_object(
            "staging", chunk["key"], body, "text/markdown",
        )["VersionId"]
        chunk["sha256"] = hashlib.sha256(body).hexdigest()
        self.publish_manifest()

    def test_contents_only_detection_is_conservative(self):
        self.assertTrue(transfer.contents_only(CONTENTS_SOURCE))
        continuation = CONTENTS_SOURCE.replace("### **Table of Contents**\n", "")
        self.assertTrue(transfer.contents_only(continuation))
        self.assertFalse(transfer.contents_only(continuation.replace(" (continued)", "")))
        self.assertFalse(transfer.contents_only(continuation + "\nThe key must be rotated.\n"))
        self.assertFalse(transfer.contents_only(CONTENTS_SOURCE + "\nThe key must be rotated.\n"))
        self.assertFalse(transfer.contents_only(CONTENTS_SOURCE.replace("Table of Contents", "Topics")))
        self.assertFalse(transfer.contents_only("### Table of Contents\nOne .... 1\n"))

    def test_flex_omits_contents_only_source_before_transfer_and_review(self):
        self.replace_source(0, CONTENTS_SOURCE)
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        transfer.analyze(message)
        self.assertEqual(self.bedrock.calls, [])
        item = self.s3.objects[("analyzed", message["chunk"]["key"])]
        self.assertIn(transfer.NO_CONTENT.encode(), item["body"])

        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        transfer.analyze(message)
        self.assertEqual(self.bedrock.calls, [])
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["issues"], [])
        self.assertEqual(item["body"].decode().strip(), transfer.NO_CONTENT)

    def test_contents_only_empty_result_is_not_flagged(self):
        self.replace_source(0, CONTENTS_SOURCE)
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = self.response(markdown=transfer.NO_CONTENT)
        transfer.analyze(message)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["issues"], [])

    @patch.object(
        transfer, "check_review_issues",
        side_effect=lambda markdown, issues, *, source_id=None: (issues, []),
    )
    def test_mixed_contents_and_technical_source_is_reviewed(self, _check):
        self.replace_source(0, CONTENTS_SOURCE + "\nThe key must be rotated.\n")
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = self.response(issues=["Verify the rotation interval."])
        transfer.analyze(message)
        self.assertEqual(len(self.bedrock.calls), 1)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["issues"][0]["description"], "Verify the rotation interval.")

    @patch.object(
        transfer, "check_review_issues",
        side_effect=lambda markdown, issues, *, source_id=None: (issues, []),
    )
    def test_review_and_assemble_only_after_all_chunks_complete(self, _check):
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
        manifest_version = self.s3.objects[("reviewed", self.manifest_key)]["version"]
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")
        self.assertEqual(self.s3.objects[("reviewed", self.manifest_key)]["version"], manifest_version)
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

    def test_transient_review_repair_failure_is_retried_without_dlq(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = self.response(markdown="### Topic\n\n```json\n{")
        event = transfer_tests.TransferTest.sqs_event(message)
        with patch.dict(os.environ, {"FAILURE_LIMIT": "3", "DEAD_LETTER_QUEUE_URL": "dead"}), \
                patch.object(
                    transfer, "split_review",
                    side_effect=transfer.RetryLater("Bedrock unavailable"),
                ):
            result = transfer.analyze_handler(event, None)
        self.assertEqual(result["batchItemFailures"], [{"itemIdentifier": "0"}])
        self.assertNotIn("dead", self.sqs.messages)
        self.assertEqual(self.sqs.visibility[-1]["VisibilityTimeout"], 60)
        self.assertNotIn(("reviewed", message["chunk"]["key"]), self.s3.objects)

    def test_unsplittable_review_publishes_analyzed_draft_for_human_review(self):
        self.enable_review()
        draft = self.replace_first_draft()
        transfer.transfer(self.manifest_key)
        messages = self.sqs.messages["analyze"]
        first = messages[0]
        self.bedrock.response = self.response(markdown="### Topic\n\n```json\n{")
        with patch.object(
            transfer, "split_review",
            side_effect=transfer.InvalidModelResponse("Review cannot be split safely"),
        ), self.assertLogs(transfer.logger, "ERROR"):
            transfer.analyze(first)

        for message in messages[1:]:
            self.bedrock.response = self.response()
            transfer.analyze(message)

        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")
        item = self.s3.objects[("reviewed", first["chunk"]["key"])]
        self.assertEqual(item["body"].decode().strip(), draft.strip())
        report = json.loads(
            self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"]
        )
        self.assertEqual(len(report["issues"]), 1)
        self.assertIn("Human review is required", report["issues"][0]["description"])
        with patch.object(output, "s3", self.s3), \
                patch.object(output, "coordination", self.coordination), \
                patch.dict(os.environ, {
                    "REVIEWED_BUCKET": "reviewed", "ANALYZED_BUCKET": "analyzed",
                    "STAGING_BUCKET": "staging", "OUTPUT_BUCKET": "output",
                }):
            output.assemble(self.manifest_key)
        chapter = self.s3.objects[("output", self.source_key + ".md")]["body"].decode()
        self.assertIn("First draft.", chapter)
        self.assertIn("[!WARNING]", chapter)
        self.assertIn("Human review is required", chapter)

    def test_malformed_review_is_split_and_flagged_for_human_review(self):
        self.enable_review()
        self.replace_first_draft()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        self.bedrock.response = self.response(markdown="### Topic\n\n```json\n{")
        with patch.object(transfer, "split_review", return_value={
            "markdown": "### Topic\n\nReviewed detail.", "issues": [],
        }) as split_review, self.assertLogs(transfer.logger, "WARNING"):
            transfer.analyze(message)

        split_review.assert_called_once()
        self.assertEqual(split_review.call_args.args[0], message["chunk"])
        self.assertTrue(split_review.call_args.kwargs["force_split"])
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn("split", report["issues"][-1]["description"])
        self.assertNotIn(b"```json\n{", item["body"])
        self.assertEqual(len(self.bedrock.calls), 1)

    def test_missing_issue_section_is_recovered_without_splitting(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        primary = self.response(markdown="### Topic\n\nReviewed detail.")
        primary["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail.\n<<<END>>>"
        )
        primary["output"]["message"]["content"][0].update({
            "toolAddition": {"name": "metadata"},
            "toolRemoval": {"name": "metadata"},
        })
        primary["output"]["message"]["content"].insert(0, {
            "reasoningContent": {"reasoningText": {"text": "Reasoning", "signature": "signed"}},
        })
        continuation = self.response()
        continuation["output"]["message"]["content"][0]["text"] = (
            "<<<ISSUES>>>\nNONE\n<<<END>>>"
        )
        with patch.object(self.bedrock, "converse", side_effect=[primary, continuation]) as converse, \
                patch.object(transfer, "split_review") as split_review, \
            patch.object(transfer, "write_model_cache") as write_model_cache, \
                self.assertLogs(transfer.logger, "INFO") as logs:
            transfer.analyze(message)

        self.assertEqual(converse.call_count, 2)
        split_review.assert_not_called()
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        self.assertEqual(item["body"].decode().strip(), "### Topic\n\nReviewed detail.")
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(len(report["issues"]), 1)
        self.assertIn("Human review", report["issues"][0]["description"])
        write_model_cache.assert_not_called()
        self.assertEqual(converse.call_args.kwargs["messages"][1]["role"], "assistant")
        self.assertEqual(converse.call_args.kwargs["messages"][1]["content"], [{
            "text": "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail.\n<<<END>>>",
        }])
        self.assertEqual(converse.call_args.kwargs["inferenceConfig"]["maxTokens"], 16000)
        self.assertEqual(converse.call_args.kwargs["additionalModelRequestFields"]["reasoningConfig"],
                 {"type": "enabled", "maxReasoningEffort": "low"})
        self.assertIn("BedrockUsage stage=review operation=issue_repair", "\n".join(logs.output))
        self.assertIn("reasoning_effort=low", "\n".join(logs.output))
        self.assertIn("Recovered missing review issue section", "\n".join(logs.output))

    def test_issue_section_recovery_rejects_malformed_markdown(self):
        self.enable_review()
        chunk = self.chunks[0]
        raw = self.s3.objects[("analyzed", chunk["key"])]["body"]
        response = self.response(markdown="### Topic\n\n```json\n{")
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\n```json\n{\n<<<END>>>"
        )

        self.assertIsNone(transfer.review_markdown_without_issue_section(chunk, raw, response))

    def test_recovered_issues_are_checked_and_retained(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        primary = self.response()
        primary["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail."
        )
        continuation = self.response()
        continuation["output"]["message"]["content"][0]["text"] = (
            "<<<ISSUES>>>\n<<<ISSUE>>>\nCheck the source.\n<<<QUOTE>>>\n"
            "Reviewed detail.\n<<<END ISSUE>>>\n<<<END>>>"
        )
        issues = [{"description": "Check the source.", "quote": "Reviewed detail."}]
        with patch.object(self.bedrock, "converse", side_effect=[primary, continuation]), \
            patch.object(transfer, "check_review_issues", return_value=(list(issues), [])) as check, \
                patch.object(transfer, "split_review") as split_review:
            transfer.analyze(message)

        check.assert_called_once()
        self.assertEqual(check.call_args.args[1], issues)
        split_review.assert_not_called()
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["issues"][0], issues[0])
        self.assertIn("Human review", report["issues"][-1]["description"])

    def test_malformed_recovered_issues_fall_back_to_split(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        primary = self.response()
        primary["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail."
        )
        continuation = self.response()
        continuation["output"]["message"]["content"][0]["text"] = (
            "<<<ISSUES>>>\n<<<ISSUE>>>\nMissing quote.\n<<<END>>>"
        )
        with patch.object(self.bedrock, "converse", side_effect=[primary, continuation]), \
                patch.object(transfer, "split_review", return_value={
                    "markdown": "### Topic\n\nSplit review.", "issues": [],
                }) as split_review:
            transfer.analyze(message)

        split_review.assert_called_once()
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn("split", report["issues"][-1]["description"])

    def test_incomplete_issue_continuations_are_rejected(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        chunk = self.sqs.messages["analyze"][0]["chunk"]
        raw, text, _ = transfer.read_chunk(chunk)
        primary = self.response()
        primary["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail."
        )
        for issue_text, stop_reason in (
            ("<<<ISSUES>>>\nNONE", "end_turn"),
            ("<<<ISSUES>>>\nNONE\n<<<END>>>", "max_tokens"),
            ("<<<ISSUES>>>\nNONE\n<<<\n<<<END>>>", "end_turn"),
            ("<<<ISSUES>>>\n<<<ISSUE>>>\nMissing quote.\n<<<END>>>", "end_turn"),
        ):
            with self.subTest(issue_text=issue_text, stop_reason=stop_reason):
                continuation = self.response()
                continuation["stopReason"] = stop_reason
                continuation["output"]["message"]["content"][0]["text"] = issue_text
                with patch.dict(os.environ, {"MAX_OUTPUT_TOKENS": "64000"}), \
                    patch.object(self.bedrock, "converse", return_value=continuation) as converse:
                    self.assertIsNone(transfer.recover_review_issues(chunk, raw, text, primary))
                self.assertEqual(converse.call_args.kwargs["inferenceConfig"]["maxTokens"], 16384)

    def test_issue_recovery_retries_bedrock_throttling(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        chunk = self.sqs.messages["analyze"][0]["chunk"]
        raw, text, _ = transfer.read_chunk(chunk)
        primary = self.response()
        primary["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail."
        )
        error = ClientError({"Error": {"Code": "ThrottlingException", "Message": "busy"}},
                            "Converse")
        with patch.object(self.bedrock, "converse", side_effect=error):
            with self.assertRaises(transfer.RetryLater):
                transfer.recover_review_issues(chunk, raw, text, primary)

    def test_invalid_saved_review_is_replaced_by_a_new_model_response(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        saved = self.response(markdown="### Topic\n\n```json\n{", issues=["Check this."])
        data = json.dumps(saved).encode()
        digest = hashlib.sha256(data).hexdigest()
        self.s3.put_object("batch", f"review-check/{digest}.json", data, "application/json")
        message["review_result_sha256"] = digest
        self.bedrock.response = self.response()
        with self.assertLogs(transfer.logger, "WARNING"):
            transfer.analyze(message)
        self.assertEqual(len(self.bedrock.calls), 1)
        self.assertIn(b"Reviewed detail.", self.s3.objects[("reviewed", message["chunk"]["key"])]["body"])

    def test_malformed_review_falls_back_without_reaching_dlq(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = "<<<MARKDOWN>>>\n### Unfinished"
        self.bedrock.response = response
        event = transfer_tests.TransferTest.sqs_event(message)
        with patch.dict(os.environ, {"FAILURE_LIMIT": "3", "DEAD_LETTER_QUEUE_URL": "dead"}):
            with self.assertLogs(transfer.logger, "ERROR"):
                result = transfer.analyze_handler(event, None)
            self.assertEqual(result["batchItemFailures"], [])
        self.assertNotIn("dead", self.sqs.messages)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertIn("Human review is required", report["issues"][0]["description"])

    def test_issue_check_clears_only_with_verbatim_evidence(self):
        issues = [{"description": "Missing rotation guidance.", "quote": ""},
                  {"description": "The limit may be incorrect.", "quote": "Limit: 10."}]
        text = "### Topic\n\nRotate annually. Limit: 10."
        response = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": json.dumps([
                {"id": 1, "verdict": "resolved", "evidence": "Rotate annually."},
                {"id": 2, "verdict": "uncertain", "evidence": ""},
            ])}]}},
        }
        kept, resolved = review.parse_issue_check(response, text, issues)
        self.assertEqual(kept, [issues[1]])
        self.assertEqual(resolved, [{"issue": issues[0], "evidence": "Rotate annually."}])
        block = response["output"]["message"]["content"][0]
        block["text"] = block["text"].replace("Rotate annually.", "Rotate monthly.")
        with self.assertLogs(review.__name__, "WARNING"):
            kept, resolved = review.parse_issue_check(response, text, issues)
        self.assertEqual(len(kept), 2)
        self.assertIn("human review is still required", kept[0]["description"])
        self.assertEqual(resolved, [])
        block["text"] = json.dumps([
            {"id": 1, "verdict": "resolved", "evidence": "Rotate annually."},
            {"id": 1, "verdict": "uncertain", "evidence": ""},
        ])
        with self.assertRaisesRegex(ValueError, "decision"):
            review.parse_issue_check(response, text, issues)

    def test_flex_checks_issues_and_preserves_audit_evidence(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        first = self.response(markdown="### Topic\n\nRotate annually.", issues=[
            "<<<ISSUE>>>\nMissing rotation guidance.\n<<<QUOTE>>>\n"
            "Rotate annually.\n<<<END ISSUE>>>",
        ])
        check = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": '[{"id": 1, "verdict": "resolved", "evidence": "Rotate annually."}]',
        }]}}}
        with patch.object(self.bedrock, "converse", side_effect=[first, check]) as converse:
            transfer.analyze(message)
        self.assertEqual(converse.call_count, 2)
        self.assertEqual(converse.call_args.kwargs["serviceTier"], {"type": "flex"})
        self.assertEqual(converse.call_args.kwargs["additionalModelRequestFields"]["reasoningConfig"],
                         {"type": "enabled", "maxReasoningEffort": "medium"})
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["issues"], [])
        self.assertEqual(report["resolved_issues"][0]["evidence"], "Rotate annually.")

    def test_nonverbatim_issue_evidence_is_retried_before_retaining_the_issue(self):
        issues = [{"description": "Missing rotation guidance.", "quote": ""}]
        response = lambda evidence: {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": json.dumps([
                {"id": 1, "verdict": "resolved", "evidence": evidence},
            ])}]}},
        }
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[
                    response("Rotate yearly."), response("Rotate annually."),
                ]) as converse:
            kept, resolved = transfer.check_review_issues("### Topic\n\nRotate annually.", issues)
        self.assertEqual(converse.call_count, 2)
        self.assertEqual(kept, [])
        self.assertEqual(resolved, [{"issue": issues[0], "evidence": "Rotate annually."}])

    def test_nonverbatim_issue_evidence_remains_flagged_after_retry(self):
        issues = [{"description": "Missing rotation guidance.", "quote": ""}]
        response = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": '[{"id": 1, "verdict": "resolved", "evidence": "Rotate yearly."}]',
        }]}}}
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", return_value=response) as converse, \
                self.assertLogs(review.__name__, "WARNING"):
            kept, resolved = transfer.check_review_issues("### Topic\n\nRotate annually.", issues)
        self.assertEqual(converse.call_count, 2)
        self.assertEqual(len(kept), 1)
        self.assertIn("human review is still required", kept[0]["description"])
        self.assertEqual(resolved, [])

    def test_issue_check_retries_only_nonverbatim_evidence(self):
        issues = [
            {"description": "Uncertain limit.", "quote": ""},
            {"description": "Missing rotation guidance.", "quote": ""},
            {"description": "Missing audit guidance.", "quote": ""},
        ]
        def response(decisions):
            return {"stopReason": "end_turn", "output": {"message": {"content": [{
                "text": json.dumps(decisions),
            }]}}}
        first = response([
            {"id": 1, "verdict": "uncertain", "evidence": ""},
            {"id": 2, "verdict": "resolved", "evidence": "Rotate yearly."},
            {"id": 3, "verdict": "resolved", "evidence": "Audit monthly."},
        ])
        retry = response([
            {"id": 1, "verdict": "resolved", "evidence": "Rotate annually."},
        ])
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[first, retry]) as converse:
            kept, resolved = transfer.check_review_issues(
                "### Topic\n\nRotate annually. Audit monthly.", issues,
            )
        retry_input = json.loads(converse.call_args.kwargs["messages"][0]["content"][0]["text"])
        self.assertEqual(retry_input["issues"], [issues[1]])
        self.assertEqual(kept, [issues[0]])
        self.assertEqual(resolved, [
            {"issue": issues[2], "evidence": "Audit monthly."},
            {"issue": issues[1], "evidence": "Rotate annually."},
        ])

    def test_invalid_retry_of_issue_check_keeps_nonverbatim_issue_flagged(self):
        issues = [{"description": "Missing rotation guidance.", "quote": ""}]
        first = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": '[{"id": 1, "verdict": "resolved", "evidence": "Rotate yearly."}]',
        }]}}}
        invalid = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": "[]",
        }]}}}
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[first, invalid, invalid]):
            kept, resolved = transfer.check_review_issues("### Topic\n\nRotate annually.", issues)
        self.assertEqual(resolved, [])
        self.assertEqual(len(kept), 1)
        self.assertIn("human review is still required", kept[0]["description"])

    def test_incomplete_issue_check_is_retried_without_clearing_issues(self):
        issues = [{"description": "Check the limit.", "quote": ""}]
        def response(text):
            return {"stopReason": "end_turn", "output": {"message": {"content": [{"text": text}]}}}
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[
                    response("[]"),
                    response('[{"id": 1, "verdict": "uncertain", "evidence": ""}]'),
                ]) as converse:
            kept, resolved = transfer.check_review_issues("### Topic\n\nLimit: 10.", issues)
        self.assertEqual(converse.call_count, 2)
        self.assertEqual(kept, issues)
        self.assertEqual(resolved, [])

    def test_failed_issue_check_is_published_with_a_review_warning(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        message = self.sqs.messages["analyze"][0]
        first = self.response(issues=["Check an unclear source."])
        check = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": "[]",
        }]}}}
        with patch.object(self.bedrock, "converse", side_effect=[first, check, check]):
            transfer.analyze(message)
        item = self.s3.objects[("reviewed", message["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(report["resolved_issues"], [])
        self.assertEqual(len(report["issues"]), 1)
        self.assertIn("human review is still required", report["issues"][0]["description"])
        rendered, _ = output.mark_reviews(item["body"].decode(), report["issues"], 0)
        self.assertIn("[!WARNING]", rendered)
        self.assertIn("human review is still required", rendered)

    def test_failed_issue_check_retries_smaller_groups_and_flags_unchecked(self):
        issues = [{"description": f"Issue {number}", "quote": ""} for number in range(4)]
        def response(decisions):
            return {"stopReason": "end_turn", "output": {"message": {"content": [{
                "text": json.dumps(decisions),
            }]}}}
        invalid = response([])
        first_group = response([
            {"id": 1, "verdict": "resolved", "evidence": "Limit: 10."},
            {"id": 2, "verdict": "uncertain", "evidence": ""},
        ])
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[
                    invalid, invalid, first_group, invalid, invalid,
                ]) as converse:
            kept, resolved = transfer.check_review_issues("### Topic\n\nLimit: 10.", issues)
        self.assertEqual(converse.call_count, 5)
        requests = [json.loads(call.kwargs["messages"][0]["content"][0]["text"])["issues"]
                    for call in converse.call_args_list]
        self.assertEqual(requests, [issues, issues, issues[:2], issues[2:], issues[2:]])
        self.assertEqual(resolved, [{"issue": issues[0], "evidence": "Limit: 10."}])
        self.assertEqual(kept[0], issues[1])
        self.assertEqual([item["quote"] for item in kept[1:]], ["", ""])
        for issue, original in zip(kept[1:], issues[2:]):
            self.assertIn(original["description"], issue["description"])
            self.assertIn("human review is still required", issue["description"])

    def test_smaller_group_retries_nonverbatim_evidence_for_the_right_issue(self):
        issues = [{"description": "First issue.", "quote": ""},
                  {"description": "Second issue.", "quote": ""}]
        def response(decisions):
            return {"stopReason": "end_turn", "output": {"message": {"content": [{
                "text": json.dumps(decisions),
            }]}}}
        invalid = response([])
        unresolved = response([{"id": 1, "verdict": "unresolved", "evidence": ""}])
        nonverbatim = response([{"id": 1, "verdict": "resolved", "evidence": "Limit: 20."}])
        resolved_response = response([{"id": 1, "verdict": "resolved", "evidence": "Limit: 10."}])
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=[
                    invalid, invalid, unresolved, nonverbatim, resolved_response,
                ]) as converse:
            kept, resolved = transfer.check_review_issues("### Topic\n\nLimit: 10.", issues)
        retry = json.loads(converse.call_args.kwargs["messages"][0]["content"][0]["text"])
        self.assertEqual(retry["issues"], [issues[1]])
        self.assertEqual(kept, [issues[0]])
        self.assertEqual(resolved, [{"issue": issues[1], "evidence": "Limit: 10."}])

    def test_issue_check_does_not_hide_bedrock_errors(self):
        error = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
                            "Converse")
        with patch.object(transfer, "review_stage", review), \
                patch.object(self.bedrock, "converse", side_effect=error):
            with self.assertRaises(ClientError):
                transfer.check_review_issues("### Topic", [{"description": "Check.", "quote": ""}])

    def test_review_preserves_backslashes_and_rejects_missing_markers(self):
        markdown = "### Path\n\nUse `C:\\new\\file`."
        self.assertEqual(review.parse_response(self.response(markdown))["markdown"], markdown)
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = markdown
        with self.assertRaisesRegex(ValueError, "markers"):
            review.parse_response(response)
        response["stopReason"] = "malformed_model_output"
        with self.assertRaises(review.InvalidReviewResponse):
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

    def test_copied_issue_template_is_not_published_as_a_human_issue(self):
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\n<<<ISSUE>>>\n"
            "Description of the issue\n<<<QUOTE>>>\nNONE\n<<<END ISSUE>>>\n<<<END>>>"
        )
        with self.assertRaisesRegex(ValueError, "copied the issue template"):
            review.parse_response(response)

    def test_issue_quote_can_follow_marker_on_same_line(self):
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nAffected text.\n<<<ISSUES>>>\n"
            "<<<ISSUE>>>\nMissing example.\n<<<QUOTE>>>Affected text.\n"
            "<<<END ISSUE>>>\n<<<END>>>"
        )
        self.assertEqual(review.parse_response(response)["issues"], [
            {"description": "Missing example.", "quote": "Affected text."},
        ])

    def test_split_issue_markers_and_extra_end_are_handled(self):
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nAffected text.\n<<<END>>>\n\n<<<ISSUES>>>\n"
            "<<<ISSUE>>>Missing example.<<<\nQUOTE>>>Affected text.<<<\nEND ISSUE>>>\n<<<END>>>"
        )
        self.assertEqual(review.parse_response(response), {
            "markdown": "### Topic\n\nAffected text.",
            "issues": [{"description": "Missing example.", "quote": "Affected text."}],
        })

    def test_partial_quote_marker_and_extra_end_issue_are_handled(self):
        response = self.response()
        block = response["output"]["message"]["content"][0]
        block["text"] = ("<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\n"
                         "<<<ISSUE>>>\nMissing detail.\n<<<QUOTE>>Text.\n"
                         "<<<END ISSUE>>>\n<<<END>>>")
        self.assertEqual(review.parse_response(response)["issues"], [
            {"description": "Missing detail.", "quote": "Text."},
        ])
        block["text"] = ("<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\nNONE\n"
                         "<<<END ISSUE>>>\n<<<END>>>")
        self.assertEqual(review.parse_response(response)["issues"], [])
        block["text"] = ("<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\nNONE\n"
                         "<<<END ISSUES>>>\n<<<END>>>")
        self.assertEqual(review.parse_response(response)["issues"], [])

    def test_empty_issue_section_with_partial_markers_has_no_false_warning(self):
        response = self.response()
        block = response["output"]["message"]["content"][0]
        for suffix in ("<<<", "<<<END ISSUE>>", "<<<\n>>>"):
            with self.subTest(suffix=suffix):
                block["text"] = f"<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\nNONE\n{suffix}"
                self.assertEqual(review.parse_response(response)["issues"], [])
        block["text"] = "<<<MARKDOWN>>>\n### Topic\n<<<ISSUES>>>\nNONE\n<<<\nMissing condition."
        with self.assertLogs(review.__name__, "WARNING"):
            issues = review.parse_response(response)["issues"]
        self.assertIn("Missing condition.", issues[0]["description"])

    def test_review_accepts_whitespace_on_marker_lines(self):
        response = self.response()
        response["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>  \n### Topic\n\nReviewed detail.\n"
            "<<<END>>>  \n\n<<<ISSUES>>>  \nNONE\n<<<END ISSUES>>>"
        )
        self.assertEqual(review.parse_response(response), {
            "markdown": "### Topic\n\nReviewed detail.",
            "issues": [],
        })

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

    def test_unsplittable_cached_split_retries_the_model_without_publishing_truncation(self):
        self.enable_review()
        transfer.transfer(self.manifest_key)
        chunk = self.sqs.messages["analyze"][0]["chunk"]
        draft = "```\nlong code\n```\n"
        key = transfer.split_review_key(chunk, draft)
        self.s3.put_object("batch", key, b'{"split":true}', "application/json")
        with self.assertRaisesRegex(transfer.InvalidModelResponse, "cannot be split safely"):
            transfer.split_review(chunk, draft, force_split=True)
        self.bedrock.response = {"stopReason": "max_tokens"}
        with self.assertRaisesRegex(transfer.InvalidModelResponse, "Unsplittable review was truncated"):
            transfer.split_review(chunk, draft, force_split=True)
        self.assertEqual(len(self.bedrock.calls), 1)
        self.bedrock.response = self.response(markdown="### Topic\n\nReviewed detail.")
        result = transfer.split_review(chunk, draft, force_split=True)
        self.assertEqual(result["markdown"], "### Topic\n\nReviewed detail.")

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
        self.replace_source(2, CONTENTS_SOURCE)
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
        with self.assertLogs(transfer.logger, "INFO") as logs:
            transfer.analyze_batch(message)
        self.assertTrue(any(
            "BedrockUsage stage=review operation=primary" in line
            and "service_tier=batch" in line
            for line in logs.output
        ))
        item = self.s3.objects[("reviewed", message["chunks"][2]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertEqual(item["body"].decode().strip(), transfer.NO_CONTENT)
        self.assertEqual(report["issues"], [])
        self.assertEqual(transfer.verify(self.manifest_key)["missing"], 3)
        self.assertTrue(self.sqs.messages["analyze"][1]["split_review"])
        transfer.retry_failed(self.source_key, 1)
        self.bedrock.response = self.response()
        transfer.analyze(self.sqs.messages["analyze"][0])
        transfer.analyze(self.sqs.messages["analyze"][1])
        transfer.analyze(self.sqs.messages["analyze"][2])
        self.assertEqual(transfer.verify(self.manifest_key)["chunks"], 101)

    def test_batch_missing_issue_section_reuses_review_response(self):
        for number in range(4, 101):
            body = f"Source {number}".encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        self.enable_review()
        result = transfer.transfer(self.manifest_key)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)

        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        missing_issues = self.response()
        missing_issues["output"]["message"]["content"][0]["text"] = (
            "<<<MARKDOWN>>>\n### Topic\n\nReviewed detail.\n<<<END>>>"
        )
        records = [json.dumps({
            "recordId": str(index),
            "modelOutput": missing_issues if index == 0 else self.response(),
        }) for index in range(100)]
        self.s3.put_object(
            "batch", f"jobs/{job_id}/output/input.jsonl.out",
            "\n".join(records).encode(), "application/jsonl",
        )
        self.batch.status = "Completed"
        transfer.analyze_batch(message)

        [pending] = self.sqs.messages["analyze"]
        self.assertIn("review_result_sha256", pending)
        self.assertEqual(self.dynamodb.items[(result["run"], "RUN")]["done"]["N"], "99")
        self.bedrock.response = self.response()
        self.bedrock.response["output"]["message"]["content"][0]["text"] = (
            "<<<ISSUES>>>\nNONE\n<<<END>>>"
        )
        with patch.object(transfer, "invoke_model") as invoke_model, \
            patch.object(transfer, "write_model_cache") as write_model_cache:
            transfer.analyze(pending)

        invoke_model.assert_not_called()
        write_model_cache.assert_not_called()
        self.assertEqual(len(self.bedrock.calls), 1)
        self.assertEqual(
            self.bedrock.calls[0]["messages"][1]["content"],
            missing_issues["output"]["message"]["content"],
        )
        item = self.s3.objects[("reviewed", pending["chunk"]["key"])]
        report = json.loads(self.s3.objects[("reviewed", item["metadata"]["report-key"])]["body"])
        self.assertTrue(any("Human review" in issue["description"] for issue in report["issues"]))
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")

    def test_batch_defers_flagged_result_to_flex_issue_check(self):
        for number in range(4, 101):
            body = f"Source {number}".encode()
            digest = hashlib.sha256(body).hexdigest()
            key = f"{self.prefix}revision-r__generation-g__part-000001-chunk-{number:06d}-{digest}.md"
            version = self.s3.put_object("staging", key, body, "text/markdown")["VersionId"]
            self.chunks.append({"key": key, "version_id": version, "sha256": digest})
        self.publish_manifest()
        self.enable_review()
        result = transfer.transfer(self.manifest_key)
        message = self.sqs.messages["batch-queue"][0]
        with self.assertRaises(transfer.RetryLater):
            transfer.analyze_batch(message)
        job_id = hashlib.sha256(f"{message['run']}\n{message['offset']}".encode()).hexdigest()
        records = [json.dumps({"recordId": str(i), "modelOutput": self.response(
            markdown="### Topic\n\nRotate annually.",
            issues=["<<<ISSUE>>>\nMissing rotation guidance.\n<<<QUOTE>>>\n"
                    "Rotate annually.\n<<<END ISSUE>>>"] if i == 0 else None,
        )}) for i in range(100)]
        self.s3.put_object(
            "batch", f"jobs/{job_id}/output/input.jsonl.out",
            "\n".join(records).encode(), "application/jsonl",
        )
        self.batch.status = "Completed"
        transfer.analyze_batch(message)
        self.assertEqual(self.dynamodb.items[(result["run"], "RUN")]["done"]["N"], "99")
        self.assertEqual(transfer.verify(self.manifest_key)["missing"], 1)
        [pending] = self.sqs.messages["analyze"]
        self.assertIn("review_result_sha256", pending)
        self.bedrock.response = {"stopReason": "end_turn", "output": {"message": {"content": [{
            "text": '[{"id": 1, "verdict": "resolved", "evidence": "Rotate annually."}]',
        }]}}}
        transfer.analyze(pending)
        self.assertEqual(len(self.bedrock.calls), 1)
        self.assertEqual(transfer.verify(self.manifest_key)["status"], "verified")


    def test_bedrock_usage_logs_primary_issue_check_and_split_calls(self):
        self.enable_review()
        source_id = "test-source-id"
        with patch.object(self.bedrock, "converse", return_value=self.response()), \
                self.assertLogs(transfer.logger, "INFO") as logs:
            transfer.invoke_model("review input", source_id=source_id)
        logged = "\n".join(logs.output)
        self.assertIn(
            "BedrockUsage stage=review operation=primary source_id=test-source-id",
            logged,
        )
        self.assertIn("input_tokens=10 output_tokens=5 total_tokens=15", logged)

        check = {
            "stopReason": "end_turn",
            "output": {"message": {"content": [{"text": json.dumps([
                {"id": 1, "verdict": "uncertain", "evidence": ""},
            ])}]}},
            "usage": {"inputTokens": 7, "outputTokens": 2, "totalTokens": 9},
        }
        issues = [{"description": "Check the setting.", "quote": ""}]
        with patch.object(self.bedrock, "converse", return_value=check), \
                self.assertLogs(transfer.logger, "INFO") as logs:
            transfer.check_review_issues("### Topic\n\nDraft.", issues, source_id=source_id)
        self.assertIn(
            "BedrockUsage stage=review operation=issue_check source_id=test-source-id",
            "\n".join(logs.output),
        )
        self.assertIn("attempt=1", "\n".join(logs.output))

        chunk = dict(self.chunks[0])
        chunk.update({
            "source_version_id": chunk["version_id"],
            "original_sha256": chunk["sha256"],
            "chapter_title": "Example service",
        })
        with patch.object(self.bedrock, "converse", return_value=self.response()), \
                self.assertLogs(transfer.logger, "INFO") as logs:
            transfer.split_review(chunk, "### Topic\n\nDraft.")
        self.assertIn(
            "BedrockUsage stage=review operation=split_repair "
            f"source_id={transfer.source_id_for_chunk(chunk)}",
            "\n".join(logs.output),
        )


class ReviewStackTest(unittest.TestCase):
    def test_review_uses_separate_bucket_and_review_mode(self):
        app = App()
        coordination = AlexandriaCoordinationStack(app, "Coordination")
        stack = AlexandriaReviewStack(
            app, "Review", analyzed_bucket_name="analyzed", staging_bucket_name="staging",
            coordination_table=coordination.table, coordination_layer=coordination.layer,
        )
        template = Template.from_stack(stack)
        for handler in ("transfer_handler", "analyze_handler", "batch_handler", "verify_handler"):
            template.has_resource_properties("AWS::Lambda::Function", {
                "Handler": f"transfer.transfer.{handler}", "Runtime": "python3.15",
            })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "transfer.transfer.batch_handler",
            "MemorySize": 512,
            "Architectures": ["arm64"],
            "Environment": {"Variables": Match.object_like({
                "REVIEW_MODE": "1", "SOURCE_STAGING_BUCKET": "staging", "PDF_TABLE": "pdf",
                "MAX_OUTPUT_TOKENS": "64000",
            })},
        })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "transfer.transfer.analyze_handler",
            "MemorySize": 512,
            "Architectures": ["arm64"],
        })
