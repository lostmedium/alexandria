from alexandria.alexandria_transfer import AlexandriaTransferStack


class AlexandriaReviewStack(AlexandriaTransferStack):
    def __init__(
        self, scope, construct_id, *, analyzed_bucket_name, staging_bucket_name,
        coordination_table, coordination_layer, **kwargs,
    ):
        super().__init__(
            scope, construct_id, staging_bucket_name=analyzed_bucket_name,
            review_staging_bucket_name=staging_bucket_name,
            coordination_table=coordination_table, coordination_layer=coordination_layer,
            max_output_tokens=64000, **kwargs,
        )
