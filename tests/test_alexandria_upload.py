import base64
import hashlib
import importlib.util
import io
import json
import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import quote_plus

import boto3
from aws_cdk import App, Environment
from aws_cdk.assertions import Match, Template
from boto3.dynamodb.conditions import Key

from alexandria.alexandria_upload import AlexandriaUploadStack


spec = importlib.util.spec_from_file_location(
    "upload", Path(__file__).parents[1] / "upload/upload.py",
)
upload = importlib.util.module_from_spec(spec)
with patch.object(boto3, "client"), patch.object(boto3, "resource"):
    spec.loader.exec_module(upload)


class UploadTest(unittest.TestCase):
    def setUp(self):
        self.table = Mock()
        self.table.query.return_value = {"Items": [
            {"topic": "Security", "name": "IAM guide", "fname": "guides/IAM guide.pdf"},
        ]}
        self.s3 = Mock()
        self.s3.head_object.return_value = {"VersionId": "v1"}
        self.s3.get_object.return_value = {"Body": io.BytesIO(b"# Chapter\n")}
        self.secrets = Mock()
        self.secrets.get_secret_value.return_value = {"SecretString": "test-token"}
        self.http = Mock()
        self.files = {}
        self.puts = []
        self.http.request.side_effect = self.request
        for attribute, value in (
            ("dynamodb", Mock(Table=Mock(return_value=self.table))),
            ("s3", self.s3), ("secrets", self.secrets), ("http", self.http),
        ):
            change = patch.object(upload, attribute, value)
            change.start()
            self.addCleanup(change.stop)
        environment = patch.dict(os.environ, {
            "BUCKET_NAME": "output", "TABLE_NAME": "pdf",
            "GITHUB_TOKEN_SECRET_ARN": "secret-arn",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def request(self, method, url, **kwargs):
        if url == upload.REPOSITORY:
            return Mock(status=200, data=b'{"default_branch":"main"}')
        path = url.removeprefix(upload.REPOSITORY + "/contents/").split("?")[0]
        if method == "GET":
            return Mock(status=200 if path in self.files else 404,
                        data=self.files.get(path, b""))
        payload = json.loads(kwargs["body"])
        self.puts.append((path, payload))
        self.files[path] = base64.b64decode(payload["content"])
        return Mock(status=200, data=b"{}")

    def event(self, key="guides/IAM guide.pdf.md", version="v1"):
        return {"Records": [{"s3": {
            "bucket": {"name": "output"},
            "object": {"key": quote_plus(key), "versionId": version},
        }}]}

    def test_uploads_versioned_markdown_and_topic_readme(self):
        result = upload.lambda_handler(self.event(), None)
        self.assertEqual(result, [{"key": "guides/IAM guide.pdf.md", "status": "uploaded"}])
        self.s3.get_object.assert_called_once_with(
            Bucket="output", Key="guides/IAM guide.pdf.md", VersionId="v1",
        )
        self.assertEqual(self.files["scrolls/guides/IAM%20guide.pdf.md"], b"# Chapter\n")
        self.assertEqual(self.files["README.md"], (
            "# papyrus\n\n## Security\n\n"
            "- [IAM guide](scrolls/guides/IAM%20guide.pdf.md)\n"
        ).encode())
        self.assertEqual([payload["branch"] for _, payload in self.puts], ["main", "main"])
        self.secrets.get_secret_value.assert_called_once_with(SecretId="secret-arn")

    def test_paginated_query_groups_unique_topics_and_sorts_names(self):
        self.table.query.side_effect = [
            {"Items": [
                {"topic": "zoology", "name": "Zebra", "fname": "z.pdf"},
                {"topic": "AWS", "name": "z service", "fname": "z service.pdf"},
            ], "LastEvaluatedKey": {"pk": "PDF#", "sk": "PDF#next"}},
            {"Items": [
                {"topic": "AWS", "name": "Alpha [guide]", "fname": "a#1.pdf"},
                {"topic": "zoology", "name": "aardvark", "fname": "a.pdf"},
            ]},
        ]
        self.assertEqual(upload.readme().decode(), (
            "# papyrus\n\n## AWS\n\n"
            "- [Alpha \\[guide\\]](scrolls/a%231.pdf.md)\n"
            "- [z service](scrolls/z%20service.pdf.md)\n\n"
            "## zoology\n\n"
            "- [aardvark](scrolls/a.pdf.md)\n"
            "- [Zebra](scrolls/z.pdf.md)\n"
        ))
        first, second = [call.kwargs for call in self.table.query.call_args_list]
        self.assertEqual(first["KeyConditionExpression"],
                         Key("pk").eq("PDF#") & Key("sk").begins_with("PDF#"))
        self.assertTrue(first["ConsistentRead"])
        self.assertEqual(second["ExclusiveStartKey"], {"pk": "PDF#", "sk": "PDF#next"})
        self.table.scan.assert_not_called()

    def test_unchanged_readme_is_not_uploaded(self):
        self.files["README.md"] = upload.readme()
        upload.lambda_handler(self.event(), None)
        self.assertEqual([path for path, _ in self.puts], ["scrolls/guides/IAM%20guide.pdf.md"])

    def test_unchanged_chapter_still_refreshes_readme(self):
        self.files["scrolls/guides/IAM%20guide.pdf.md"] = b"# Chapter\n"
        self.files["README.md"] = b"outdated"
        result = upload.lambda_handler(self.event(), None)
        self.assertEqual(result[0]["status"], "unchanged")
        self.assertEqual([path for path, _ in self.puts], ["README.md"])
        self.assertEqual(self.puts[0][1]["sha"],
                         hashlib.sha1(b"blob 8\0outdated").hexdigest())

    def test_superseded_output_is_not_uploaded(self):
        result = upload.lambda_handler(self.event(version="old"), None)
        self.assertEqual(result[0]["status"], "superseded")
        self.s3.get_object.assert_not_called()
        self.assertEqual([path for path, _ in self.puts], ["README.md"])

    def test_invalid_metadata_fails_without_writing(self):
        for field, value in (("topic", None), ("name", ""), ("fname", "bad\n.pdf")):
            with self.subTest(field=field):
                item = {"topic": "AWS", "name": "Guide", "fname": "guide.pdf"}
                item[field] = value
                self.table.query.return_value = {"Items": [item]}
                with self.assertRaisesRegex(ValueError, f"invalid {field}"):
                    upload.lambda_handler(self.event(), None)
        self.assertEqual(self.puts, [])

    def test_github_failures_are_not_treated_as_missing_files(self):
        for status in (401, 403, 409, 429, 500):
            with self.subTest(status=status):
                self.http.request.side_effect = None
                self.http.request.return_value = Mock(status=status, data=b"error")
                with self.assertRaisesRegex(RuntimeError, f"HTTP {status}"):
                    upload.update_file("README.md", b"new", "token", "main")

    def test_repository_not_found_fails_before_creating_files(self):
        self.http.request.side_effect = None
        self.http.request.return_value = Mock(status=404, data=b"error")
        with self.assertRaisesRegex(RuntimeError, "HTTP 404"):
            upload.lambda_handler(self.event(), None)
        self.s3.get_object.assert_not_called()

    def test_put_conflict_fails_instead_of_reporting_success(self):
        self.http.request.side_effect = [
            Mock(status=200, data=b"old"),
            Mock(status=409, data=b"conflict"),
        ]
        with self.assertRaisesRegex(RuntimeError, "HTTP 409"):
            upload.update_file("README.md", b"new", "token", "main")

    @patch.object(upload.time, "sleep")
    def test_server_error_retries_after_checking_existing_content(self, sleep):
        self.http.request.side_effect = [
            Mock(status=200, data=b"old"),
            Mock(status=500, data=b"error"),
            Mock(status=200, data=b"old"),
            Mock(status=200, data=b"{}"),
        ]
        self.assertTrue(upload.update_file("README.md", b"new", "token", "main"))
        self.assertEqual([call.args[0] for call in self.http.request.call_args_list],
                         ["GET", "PUT", "GET", "PUT"])
        sleep.assert_called_once_with(1)

    @patch.object(upload.time, "sleep")
    def test_server_error_after_success_does_not_repeat_write(self, sleep):
        self.http.request.side_effect = [
            Mock(status=200, data=b"old"),
            Mock(status=500, data=b"error"),
            Mock(status=200, data=b"new"),
        ]
        self.assertTrue(upload.update_file("README.md", b"new", "token", "main"))
        self.assertEqual([call.args[0] for call in self.http.request.call_args_list],
                         ["GET", "PUT", "GET"])

    @patch.object(upload.time, "sleep")
    def test_server_error_does_not_overwrite_concurrent_change(self, sleep):
        self.http.request.side_effect = [
            Mock(status=200, data=b"old"),
            Mock(status=500, data=b"error"),
            Mock(status=200, data=b"other"),
        ]
        with self.assertRaisesRegex(RuntimeError, "HTTP 500"):
            upload.update_file("README.md", b"new", "token", "main")
        self.assertEqual(self.http.request.call_count, 3)

    @patch.object(upload.time, "sleep")
    def test_persistent_server_error_fails_after_bounded_retries(self, sleep):
        self.http.request.side_effect = [
            Mock(status=404, data=b""),
            Mock(status=500, data=b"error"), Mock(status=404, data=b""),
            Mock(status=500, data=b"error"), Mock(status=404, data=b""),
            Mock(status=500, data=b"error"), Mock(status=404, data=b""),
            Mock(status=500, data=b"error"),
        ]
        with self.assertRaisesRegex(RuntimeError, "HTTP 500"):
            upload.update_file("README.md", b"new", "token", "main")
        self.assertEqual([call.args[0] for call in self.http.request.call_args_list],
                         ["GET", "PUT", "GET", "PUT", "GET", "PUT", "GET", "PUT"])
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])

    def test_missing_version_and_unexpected_bucket_fail(self):
        event = self.event()
        del event["Records"][0]["s3"]["object"]["versionId"]
        with self.assertRaisesRegex(ValueError, "no version ID"):
            upload.lambda_handler(event, None)
        event = self.event()
        event["Records"][0]["s3"]["bucket"]["name"] = "other"
        with self.assertRaisesRegex(ValueError, "Unexpected upload object"):
            upload.lambda_handler(event, None)
        self.assertEqual(self.puts, [])

    def test_s3_test_event_does_not_access_secret(self):
        self.assertEqual(upload.lambda_handler({"Event": "s3:TestEvent"}, None), [])
        self.secrets.get_secret_value.assert_not_called()

    def test_unconfigured_token_fails_before_github_request(self):
        for token in ("<EMPTY>", " <EMPTY>\n", "", " \n"):
            with self.subTest(token=token):
                self.secrets.get_secret_value.return_value = {"SecretString": token}
                with self.assertRaisesRegex(ValueError, "GitHub token secret is not configured"):
                    upload.lambda_handler(self.event(), None)
        self.http.request.assert_not_called()
        self.table.query.assert_not_called()
        self.s3.get_object.assert_not_called()


class UploadStackTest(unittest.TestCase):
    def test_upload_stack_creates_placeholder_secret_and_query_only_trigger(self):
        stack = AlexandriaUploadStack(
            App(), "Upload", output_bucket_name="output",
            env=Environment(account="123456789012", region="us-east-2"),
        )
        template = Template.from_stack(stack)
        template.has_resource_properties("AWS::SecretsManager::Secret", {
            "Name": "alexandria/github-token",
            "SecretString": "<EMPTY>",
            "GenerateSecretString": Match.absent(),
        })
        template.has_resource_properties("AWS::Lambda::Function", {
            "Handler": "upload.lambda_handler", "ReservedConcurrentExecutions": 1,
            "Runtime": "python3.15",
            "Timeout": 900, "DeadLetterConfig": Match.object_like({"TargetArn": Match.any_value()}),
        })
        template.has_resource_properties("Custom::S3BucketNotifications", {
            "NotificationConfiguration": {"LambdaFunctionConfigurations": [
                Match.object_like({
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {"Key": {"FilterRules": [{"Name": "suffix", "Value": ".md"}]}},
                }),
            ]},
        })
        template.has_resource_properties("AWS::Lambda::EventInvokeConfig", {
            "MaximumRetryAttempts": 2, "MaximumEventAgeInSeconds": 21600,
        })
        resources = template.to_json()["Resources"]
        actions = []
        for resource in resources.values():
            if resource["Type"] == "AWS::IAM::Policy":
                for statement in resource["Properties"]["PolicyDocument"]["Statement"]:
                    action = statement["Action"]
                    actions.extend([action] if isinstance(action, str) else action)
            if resource["Type"] == "AWS::SecretsManager::Secret":
                self.assertEqual(resource["DeletionPolicy"], "Retain")
        self.assertEqual([action for action in actions if action.startswith("dynamodb:")],
                         ["dynamodb:Query"])
        self.assertIn("secretsmanager:GetSecretValue", actions)


if __name__ == "__main__":
    unittest.main()
