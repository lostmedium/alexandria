from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Size,
    Stack,
    ArnFormat,
    aws_dynamodb as dynamodb,
    aws_ecr_assets as ecr_assets,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_logs as logs,
    aws_s3 as s3,
    aws_s3_notifications as notifications,
    aws_sqs as sqs,
)
from constructs import Construct


class AlexandriaProcessingStack(Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, download_bucket_name: str,
        coordination_table: dynamodb.ITable, cleanup_function_name: str, **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        bucket = s3.Bucket.from_bucket_name(self, "PdfDownloads", download_bucket_name)
        parts = s3.Bucket(
            self, "PdfParts",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            versioned=True,
            lifecycle_rules=[s3.LifecycleRule(
                expiration=Duration.days(60),
                noncurrent_version_expiration=Duration.days(7),
            )],
        )
        markdown = s3.Bucket(
            self, "Markdown",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            versioned=True,
            lifecycle_rules=[s3.LifecycleRule(
                expiration=Duration.days(60),
                noncurrent_version_expiration=Duration.days(7),
            )],
        )
        chunks = s3.Bucket(
            self, "Chunks",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            versioned=True,
            lifecycle_rules=[s3.LifecycleRule(
                expiration=Duration.days(60),
                noncurrent_version_expiration=Duration.days(7),
            )],
        )
        self.parts_bucket_name = parts.bucket_name
        self.markdown_bucket_name = markdown.bucket_name
        self.chunks_bucket_name = chunks.bucket_name
        conversion_cache = s3.Bucket(
            self, "ConversionCache",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            versioned=True,
            lifecycle_rules=[s3.LifecycleRule(
                expiration=Duration.days(365),
                noncurrent_version_expiration=Duration.days(7),
            )],
        )

        for name, source, destination, handler, suffix in [
            ("Split", bucket, parts, "processing.split_handler", None),
            ("Convert", parts, markdown, "processing.convert_handler", ".pdf"),
            ("Chunk", markdown, chunks, "processing.chunk_handler", ".md"),
        ]:
            dlq = sqs.Queue(
                self, f"{name}DeadLetterQueue",
                encryption=sqs.QueueEncryption.SQS_MANAGED,
                retention_period=Duration.days(14),
                removal_policy=RemovalPolicy.RETAIN,
            )
            queue = sqs.Queue(
                self, f"{name}Queue",
                encryption=sqs.QueueEncryption.SQS_MANAGED,
                visibility_timeout=Duration.minutes(90),
                retention_period=Duration.days(14),
                dead_letter_queue=sqs.DeadLetterQueue(queue=dlq, max_receive_count=100),
                removal_policy=RemovalPolicy.RETAIN,
            )
            processing_logs = logs.LogGroup(
                self, f"{name}Logs",
                retention=logs.RetentionDays.ONE_MONTH,
                removal_policy=RemovalPolicy.RETAIN,
            )
            function = lambda_.DockerImageFunction(
                self, f"{name}Function",
                architecture=lambda_.Architecture.X86_64,
                code=lambda_.DockerImageCode.from_image_asset(
                    str(Path(__file__).parent.parent),
                    file="processing/Dockerfile",
                    platform=ecr_assets.Platform.LINUX_AMD64,
                    exclude=[
                        ".git", "cdk.out", "**/__pycache__", "tests", ".venv",
                        "alexandria", "download", "cleanup", "staging",
                        "README.md", "LICENSE", "app.py", "cdk.json", "requirements.txt",
                    ],
                    cmd=[handler],
                ),
                timeout=Duration.minutes(15),
                memory_size=1024 if name == "Split" else 512,
                ephemeral_storage_size=Size.gibibytes(1),
                environment={
                    "DESTINATION_BUCKET": destination.bucket_name,
                    "SOURCE_BUCKET": bucket.bucket_name,
                    "CHUNKS_BUCKET": chunks.bucket_name,
                    "COORDINATION_TABLE": coordination_table.table_name,
                    "CLEANUP_FUNCTION_NAME": cleanup_function_name,
                    "QUEUE_URL": queue.queue_url,
                },
                log_group=processing_logs,
            )
            source.grant_read(function)
            destination.grant_put(function)
            bucket.grant_read(function)
            coordination_table.grant_read_write_data(function)
            if name == "Split":
                queue.grant_send_messages(function)
                destination.grant_read(function)
                chunks.grant_put(function)
                function.add_to_role_policy(iam.PolicyStatement(
                    actions=["lambda:InvokeFunction"],
                    resources=[self.format_arn(
                        service="lambda", resource="function",
                        resource_name=cleanup_function_name,
                        arn_format=ArnFormat.COLON_RESOURCE_NAME,
                    )],
                ))
            if name == "Convert":
                markdown.grant_read(function)
                conversion_cache.grant_read(function)
                conversion_cache.grant_put(function)
                function.add_environment("CONVERSION_CACHE_BUCKET", conversion_cache.bucket_name)
            if name == "Chunk":
                chunks.grant_read(function)
                chunks.grant_delete(function)
            function.add_event_source(event_sources.SqsEventSource(
                queue, batch_size=1, report_batch_item_failures=True,
                max_concurrency=10 if name == "Convert" else None,
            ))
            filters = [s3.NotificationKeyFilter(suffix=suffix)] if suffix else []
            source.add_event_notification(
                s3.EventType.OBJECT_CREATED,
                notifications.SqsDestination(queue),
                *filters,
            )

        CfnOutput(self, "PartsBucketName", value=parts.bucket_name)
        CfnOutput(self, "MarkdownBucketName", value=markdown.bucket_name)
        CfnOutput(self, "ChunkBucketName", value=chunks.bucket_name)
        CfnOutput(self, "ConversionCacheBucketName", value=conversion_cache.bucket_name)
