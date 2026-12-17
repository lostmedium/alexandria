from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Size,
    Stack,
    aws_dynamodb as dynamodb,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_s3 as s3,
    aws_s3_notifications as notifications,
    aws_sqs as sqs,
)
from constructs import Construct


class AlexandriaOutputStack(Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, reviewed_bucket_name: str,
        analyzed_bucket_name: str,
        staging_bucket_name: str, coordination_table: dynamodb.ITable,
        coordination_layer: lambda_.ILayerVersion, review_queue: sqs.IQueue, **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        analyzed = s3.Bucket.from_bucket_name(self, "Analyzed", analyzed_bucket_name)
        reviewed = s3.Bucket.from_bucket_name(self, "Reviewed", reviewed_bucket_name)
        staging = s3.Bucket.from_bucket_name(self, "Staging", staging_bucket_name)
        output = s3.Bucket(
            self, "Output",
            bucket_name=f"alexandria-output-{self.account}-{self.region}",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            versioned=True,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[s3.LifecycleRule(noncurrent_version_expiration=Duration.days(7))],
        )
        self.output_bucket_name = output.bucket_name
        dead_letter = sqs.Queue(
            self, "OutputDeadLetterQueue",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            retention_period=Duration.days(14),
            removal_policy=RemovalPolicy.RETAIN,
        )
        queue = sqs.Queue(
            self, "OutputQueue",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            visibility_timeout=Duration.minutes(90),
            retention_period=Duration.days(14),
            dead_letter_queue=sqs.DeadLetterQueue(queue=dead_letter, max_receive_count=100),
            removal_policy=RemovalPolicy.RETAIN,
        )
        assemble = lambda_.Function(
            self, "OutputFunction",
            runtime=lambda_.Runtime.PYTHON_3_15,
            architecture=lambda_.Architecture.ARM_64,
            handler="output.lambda_handler",
            code=lambda_.Code.from_asset(
                str(Path(__file__).parent.parent / "output"),
                exclude=["__pycache__", "*.pyc"],
            ),
            timeout=Duration.minutes(15),
            memory_size=512,
            ephemeral_storage_size=Size.mebibytes(512),
            layers=[coordination_layer],
            environment={
                "ANALYZED_BUCKET": analyzed.bucket_name,
                "REVIEWED_BUCKET": reviewed.bucket_name,
                "STAGING_BUCKET": staging.bucket_name,
                "OUTPUT_BUCKET": output.bucket_name,
                "COORDINATION_TABLE": coordination_table.table_name,
                "QUEUE_URL": queue.queue_url,
            },
        )
        analyzed.grant_read(assemble)
        reviewed.grant_read(assemble)
        staging.grant_read(assemble)
        output.grant_put(assemble)
        coordination_table.grant_read_write_data(assemble)
        assemble.add_event_source(event_sources.SqsEventSource(
            queue, batch_size=1, report_batch_item_failures=True,
        ))
        analyzed.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            notifications.SqsDestination(review_queue),
            s3.NotificationKeyFilter(suffix="__manifest.json"),
        )
        reviewed.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            notifications.SqsDestination(queue),
            s3.NotificationKeyFilter(suffix="__manifest.json"),
        )
        CfnOutput(self, "OutputBucketName", value=output.bucket_name)
        CfnOutput(self, "OutputFunctionName", value=assemble.function_name)
