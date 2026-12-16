from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_logs as logs,
    aws_s3 as s3,
    aws_s3_notifications as notifications,
    aws_sqs as sqs,
)
from constructs import Construct


MODEL_ID = "global.amazon.nova-2-lite-v1:0"
FOUNDATION_MODEL = "amazon.nova-2-lite-v1:0"


class AlexandriaTransferStack(Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, staging_bucket_name: str,
        coordination_table: dynamodb.ITable, coordination_layer: lambda_.ILayerVersion,
        analyze_concurrency: int = 50, max_output_tokens: int = 32000,
        review_staging_bucket_name: str | None = None, **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        staging = s3.Bucket.from_bucket_name(self, "Staging", staging_bucket_name)
        review_mode = review_staging_bucket_name is not None
        analyzed = s3.Bucket(
            self, "Reviewed" if review_mode else "Analyzed",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            versioned=True,
            lifecycle_rules=[
                s3.LifecycleRule(noncurrent_version_expiration=Duration.days(7)),
                s3.LifecycleRule(expiration=Duration.days(365), prefix="cache/"),
            ],
        )
        self.analyzed_bucket_name = analyzed.bucket_name
        if review_mode:
            self.reviewed_bucket_name = analyzed.bucket_name
            source_staging = s3.Bucket.from_bucket_name(
                self, "SourceStaging", review_staging_bucket_name,
            )
            pdf_table = dynamodb.Table.from_table_name(self, "PdfTable", "pdf")
        batch_bucket = s3.Bucket(
            self, "Batch",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[s3.LifecycleRule(expiration=Duration.days(60))],
        )
        tracking = dynamodb.Table(
            self, "Tracking",
            partition_key=dynamodb.Attribute(name="pk", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="sk", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires",
            removal_policy=RemovalPolicy.DESTROY,
        )

        queues, dead_letter_queues = {}, {}
        # Analyze moves messages to its DLQ itself (RETRY_LIMIT, FAILURE_LIMIT); 100 is a backstop.
        for name, receives in (("Transfer", 5), ("Analyze", 100), ("Batch", 1000), ("Verify", 100)):
            dlq = sqs.Queue(
                self, f"{name}DeadLetterQueue",
                encryption=sqs.QueueEncryption.SQS_MANAGED,
                retention_period=Duration.days(14),
                removal_policy=RemovalPolicy.RETAIN,
            )
            dead_letter_queues[name] = dlq
            queues[name] = sqs.Queue(
                self, f"{name}Queue",
                encryption=sqs.QueueEncryption.SQS_MANAGED,
                visibility_timeout=Duration.minutes(90),
                retention_period=Duration.days(14),
                dead_letter_queue=sqs.DeadLetterQueue(queue=dlq, max_receive_count=receives),
                removal_policy=RemovalPolicy.RETAIN,
            )

        # Global CRIS authorizes the profile, the source-Region model and the Region-less model.
        model_resources = [
            self.format_arn(service="bedrock", resource="inference-profile", resource_name=MODEL_ID),
            self.format_arn(
                service="bedrock", account="", resource="foundation-model",
                resource_name=FOUNDATION_MODEL,
            ),
            self.format_arn(
                service="bedrock", region="", account="", resource="foundation-model",
                resource_name=FOUNDATION_MODEL,
            ),
            self.format_arn(
                service="bedrock", region="*", account="", resource="foundation-model",
                resource_name=FOUNDATION_MODEL,
            ),
        ]
        job_arn = self.format_arn(
            service="bedrock", resource="model-invocation-job", resource_name="*",
        )
        batch_role = iam.Role(
            self, "BatchServiceRole",
            assumed_by=iam.ServicePrincipal("bedrock.amazonaws.com", conditions={
                "StringEquals": {"aws:SourceAccount": self.account},
                "ArnLike": {"aws:SourceArn": job_arn},
            }),
        )
        batch_bucket.grant_read(batch_role, "jobs/*")
        batch_bucket.grant_put(batch_role, "jobs/*")
        batch_role.add_to_policy(iam.PolicyStatement(
            actions=["bedrock:InvokeModel"], resources=model_resources,
        ))
        functions = {}
        for name, handler in (
            ("Transfer", "transfer.transfer_handler"),
            ("Analyze", "transfer.analyze_handler"),
            ("Batch", "transfer.batch_handler"),
            ("Verify", "transfer.verify_handler"),
        ):
            function_logs = logs.LogGroup(
                self, f"{name}Logs",
                retention=logs.RetentionDays.ONE_MONTH,
                removal_policy=RemovalPolicy.RETAIN,
            )
            function = lambda_.Function(
                self, f"{name}Function",
                runtime=lambda_.Runtime.PYTHON_3_15,
                architecture=lambda_.Architecture.ARM_64,
                handler=handler.replace("transfer.", "transfer.transfer.") if review_mode else handler,
                code=lambda_.Code.from_asset(
                    str(Path(__file__).parent.parent if review_mode
                        else Path(__file__).parent.parent / "transfer"),
                    exclude=(
                        [".git", "cdk.out", ".venv", "**/__pycache__", "tests", "alexandria",
                         "cleanup", "coordination", "download", "output", "processing",
                         "staging", "README.md", "LICENSE", "app.py", "cdk.json",
                         "requirements.txt"]
                        if review_mode else ["__pycache__", "*.pyc"]
                    ),
                ),
                timeout=Duration.minutes(15),
                memory_size=512,
                layers=[coordination_layer],
                environment={
                    "STAGING_BUCKET": staging.bucket_name,
                    "ANALYZED_BUCKET": analyzed.bucket_name,
                    "BATCH_BUCKET": batch_bucket.bucket_name,
                    "BATCH_QUEUE_URL": queues["Batch"].queue_url,
                    "BATCH_ROLE_ARN": batch_role.role_arn,
                    "TRACKING_TABLE": tracking.table_name,
                    "COORDINATION_TABLE": coordination_table.table_name,
                    "ANALYZE_QUEUE_URL": queues["Analyze"].queue_url,
                    "VERIFY_QUEUE_URL": queues["Verify"].queue_url,
                    "QUEUE_URL": queues[name].queue_url,
                    "MODEL_ID": MODEL_ID,
                    "MAX_OUTPUT_TOKENS": str(max_output_tokens),
                },
                log_group=function_logs,
            )
            staging.grant_read(function)
            analyzed.grant_read(function)
            if review_mode:
                function.add_environment("REVIEW_MODE", "1")
                function.add_environment("SOURCE_STAGING_BUCKET", source_staging.bucket_name)
                function.add_environment("PDF_TABLE", pdf_table.table_name)
                source_staging.grant_read(function)
                pdf_table.grant_read_data(function)
            functions[name] = function

        transfer, analyze, batch, verify = (
            functions[name] for name in ("Transfer", "Analyze", "Batch", "Verify")
        )
        tracking.grant_read_write_data(transfer)
        tracking.grant_read_write_data(analyze)
        tracking.grant_read_write_data(batch)
        tracking.grant_read_write_data(verify)
        coordination_table.grant_read_write_data(transfer)
        coordination_table.grant_read_write_data(analyze)
        batch_bucket.grant_read_write(transfer)
        batch_bucket.grant_read_write(batch)
        batch_bucket.grant_put(analyze, "recovery/*")
        if review_mode:
            batch_bucket.grant_read(analyze, "split-review/*")
            batch_bucket.grant_put(analyze, "split-review/*")
            batch_bucket.grant_read(analyze, "review-check/*")
            queues["Analyze"].grant_send_messages(batch)
        batch_bucket.grant_read(verify)
        queues["Analyze"].grant_send_messages(transfer)
        queues["Batch"].grant_send_messages(transfer)
        queues["Analyze"].grant_send_messages(verify)
        queues["Batch"].grant_send_messages(verify)
        queues["Verify"].grant_send_messages(transfer)
        queues["Verify"].grant_send_messages(analyze)
        queues["Verify"].grant_send_messages(batch)
        analyzed.grant_put(analyze)
        analyzed.grant_put(batch)
        analyze.add_environment("FAILURE_LIMIT", "3")
        analyze.add_environment("RETRY_LIMIT", "60")
        analyze.add_environment("DEAD_LETTER_QUEUE_URL", dead_letter_queues["Analyze"].queue_url)
        dead_letter_queues["Analyze"].grant_send_messages(analyze)
        analyze.add_to_role_policy(iam.PolicyStatement(
            actions=["bedrock:InvokeModel"], resources=model_resources,
        ))
        batch.add_environment("FAILURE_LIMIT", "3")
        batch.add_environment("RETRY_VISIBILITY", "300")
        batch.add_environment("DEAD_LETTER_QUEUE_URL", dead_letter_queues["Batch"].queue_url)
        dead_letter_queues["Batch"].grant_send_messages(batch)
        batch.add_to_role_policy(iam.PolicyStatement(
            actions=["bedrock:CreateModelInvocationJob"], resources=[job_arn, *model_resources],
        ))
        batch.add_to_role_policy(iam.PolicyStatement(
            actions=["bedrock:GetModelInvocationJob"], resources=[job_arn],
        ))
        batch.add_to_role_policy(iam.PolicyStatement(
            actions=["iam:PassRole"], resources=[batch_role.role_arn],
            conditions={"StringEquals": {"iam:PassedToService": "bedrock.amazonaws.com"}},
        ))
        analyzed.grant_put(verify)
        analyzed.grant_delete(verify)
        coordination_table.grant_read_write_data(verify)

        transfer.add_event_source(event_sources.SqsEventSource(queues["Transfer"], batch_size=1))
        analyze.add_event_source(event_sources.SqsEventSource(
            queues["Analyze"], batch_size=1, report_batch_item_failures=True,
            max_concurrency=analyze_concurrency,
        ))
        batch.add_event_source(event_sources.SqsEventSource(
            queues["Batch"], batch_size=1, report_batch_item_failures=True, max_concurrency=2,
        ))
        verify.add_event_source(event_sources.SqsEventSource(
            queues["Verify"], batch_size=1, report_batch_item_failures=True,
        ))
        if review_mode:
            self.review_queue = queues["Transfer"]
        else:
            staging.add_event_notification(
                s3.EventType.OBJECT_CREATED,
                notifications.SqsDestination(queues["Transfer"]),
                s3.NotificationKeyFilter(suffix="__manifest.json"),
            )

        CfnOutput(self, "ReviewedBucketName" if review_mode else "AnalyzedBucketName",
                  value=analyzed.bucket_name)
        CfnOutput(self, "BatchBucketName", value=batch_bucket.bucket_name)
        CfnOutput(self, "TransferFunctionName", value=transfer.function_name)
        CfnOutput(self, "VerifyFunctionName", value=verify.function_name)
