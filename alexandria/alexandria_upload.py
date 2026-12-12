from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_s3 as s3,
    aws_s3_notifications as notifications,
    aws_secretsmanager as secretsmanager,
    aws_sqs as sqs,
)
from constructs import Construct


class AlexandriaUploadStack(Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, output_bucket_name: str, **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        bucket = s3.Bucket.from_bucket_name(self, "Output", output_bucket_name)
        table = dynamodb.Table.from_table_name(self, "PdfTable", "pdf")
        secret_resource = secretsmanager.CfnSecret(
            self, "GitHubToken",
            name="alexandria/github-token",
            description="GitHub token with Contents read/write access to lostmedium/papyrus",
            secret_string="<EMPTY>",
        )
        secret_resource.apply_removal_policy(RemovalPolicy.RETAIN)
        secret = secretsmanager.Secret.from_secret_complete_arn(
            self, "Token", secret_resource.ref,
        )
        dead_letter = sqs.Queue(
            self, "UploadDeadLetterQueue",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            retention_period=Duration.days(14),
            removal_policy=RemovalPolicy.RETAIN,
        )
        upload = lambda_.Function(
            self, "UploadFunction",
            runtime=lambda_.Runtime.PYTHON_3_13,
            architecture=lambda_.Architecture.ARM_64,
            handler="upload.lambda_handler",
            code=lambda_.Code.from_asset(
                str(Path(__file__).parent.parent / "upload"),
                exclude=["__pycache__", "*.pyc"],
            ),
            timeout=Duration.minutes(15),
            memory_size=1024,
            reserved_concurrent_executions=1,
            dead_letter_queue=dead_letter,
            retry_attempts=2,
            max_event_age=Duration.hours(6),
            environment={
                "BUCKET_NAME": bucket.bucket_name,
                "TABLE_NAME": table.table_name,
                "GITHUB_TOKEN_SECRET_ARN": secret.secret_arn,
            },
        )
        bucket.grant_read(upload)
        secret.grant_read(upload)
        upload.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:Query"], resources=[table.table_arn],
        ))
        bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            notifications.LambdaDestination(upload),
            s3.NotificationKeyFilter(suffix=".md"),
        )
        CfnOutput(self, "GitHubTokenSecretArn", value=secret.secret_arn)
        CfnOutput(self, "UploadFunctionName", value=upload.function_name)
        CfnOutput(self, "UploadDeadLetterQueueUrl", value=dead_letter.queue_url)
