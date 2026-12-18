# alexandria

Alexandria downloads PDFs, converts them to Markdown, and prepares chunks for
AI processing. It stages a completed PDF's chunks and a manifest in S3, then
analyzes every staged chunk with Amazon Nova 2 Lite on Amazon Bedrock and writes
the verified results to an analyzed bucket. A second Nova review compares each
analysis with its staged source and writes verified results to a reviewed bucket.
It assembles the reviewed chunks into one Markdown chapter per PDF in an output
bucket, then uploads it to the `lostmedium/papyrus` GitHub repository.

The downloader checks RSS feeds and pending manual PDFs daily at 00:00 UTC. S3 events and SQS
queues start processing when a PDF is uploaded. Staging runs after all parts of
that PDF have been chunked, rather than on a schedule. Analysis runs after
staging publishes that PDF's manifest.

## Deployment

The CDK app deploys to `us-east-2` using the `lukach` bootstrap qualifier.
Application ZIP functions use Python 3.15; the processing image uses Python 3.14.
CDK-generated S3 notification handlers use Python 3.13.
The processing dependencies are listed separately in
`processing/requirements.txt`; they cannot yet be installed on Python 3.15
because ONNX Runtime has no compatible distribution.
Deployment requires Python 3.14, the AWS CDK CLI, AWS credentials, and a running
Docker daemon for the processing images. Create a Python 3.14 environment and
install the dependencies, then deploy:

```sh
python3.14 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
cdk deploy AlexandriaDynamodbStack AlexandriaCoordinationStack \
  AlexandriaDownloadStack AlexandriaProcessingStack AlexandriaCleanupStack \
  AlexandriaStagingStack AlexandriaTransferStack AlexandriaReviewStack \
  AlexandriaOutputStack AlexandriaUploadStack
```

If CDK reports that the jsii package cache has insecure permissions, disable
the cache for the current terminal before running `cdk diff` or `cdk deploy`:

```sh
export JSII_RUNTIME_PACKAGE_CACHE=disabled
```

Deploy outside the download schedule. The cleanup, staging, transfer, review and output
stacks must be ready before the downloader runs. The `pdf` table is retained when its stack is
deleted; handle any retained table before creating a replacement with the same
name.

### Upgrading an existing deployment

Drain the processing queues and wait for in-flight work to finish before
deploying the coordination changes. Events for older parts and Markdown files
have no generation identifier and are skipped. Existing PDFs do not trigger
processing on deployment; upload them again to create completion markers and
staging manifests.

If upgrading from a combined download/processing stack, the new processing
buckets and queues do not automatically receive retained data or pending
messages. If cleanup and staging were deployed inside
`AlexandriaProcessingStack`, pause downloads and deploy the updated processing
stack before deploying the separate cleanup and staging stacks. The old
staging bucket is retained but is not automatically migrated.

When upgrading the processing performance changes, deploy the coordination
layer and processing stack together with their dependent download and staging
stacks. Drain queues and wait for in-flight work first. Already-split versions
keep their existing part sizes; upload a PDF as a new S3 version to use 50-page
parts. Completed part records created before chunk-count tracking cannot be
verified for staging; re-upload those PDFs to regenerate their records and
chunks.

Before upgrading from Claude analysis, drain the transfer, analyze and verify
queues and wait for in-flight work to finish. Deploy the updated transfer stack,
then invoke transfer for existing PDFs to generate Nova analyses. Existing
manifests do not automatically generate new events on deployment.

## PDF sources

`AlexandriaDynamodbStack` creates the `pdf` table with string partition key `pk`
and sort key `sk`. Add records manually using `PDF#` as the partition key and
`PDF#<fname>` as the sort key. Point-in-time recovery and deletion protection
are enabled; recovery incurs additional charges. Disable deletion protection
before intentionally deleting the table.

For example, add the IAM user guide with these string attributes:

```json
{
  "pk": "PDF#",
  "sk": "PDF#iam-ug.pdf",
  "name": "AWS Identity and Access Management",
  "topic": "Security",
  "fname": "iam-ug.pdf",
  "link": "https://docs.aws.amazon.com/IAM/latest/UserGuide/iam-ug.pdf",
  "rss": "https://docs.aws.amazon.com/IAM/latest/UserGuide/aws-iam-release-notes.rss",
  "lastupdate": "TBD"
}
```

For RSS sources, each `rss` must be an RSS 2.0 feed with dated items. The downloader compares
the latest `pubDate` with `lastupdate`. If they differ, it downloads and validates
the PDF at `link`, then compares its SHA-256 with the stored PDF. Identical bytes
log `PdfContentUnchanged` and update `lastupdate` without cleanup, upload or new
processing events. New uploads store the hash in S3 metadata; older or manually
uploaded PDFs without that metadata are hashed by reading their exact stored
version. A version blocked by a failed replacement is rebuilt even if identical,
because its intermediates may already have been removed.
For changed PDFs, it deletes the current parts, Markdown and chunks for that
source key and uploads under `fname`. It updates `lastupdate` only after the
upload succeeds or unchanged content is confirmed.
The downloader can also be invoked manually with an empty event
(`{}`).

For a source without RSS, omit `rss` and `lastupdate` and instead add the
DynamoDB Boolean attribute `"download_pending": true`. The downloader checks
the PDF once and sets `download_pending` to `false` after a successful upload or
an unchanged-content comparison. Set it back to `true` after reviewing the
source to check it on the next run. Failed checks remain pending for retry.
Wait for an in-progress check to finish before re-enabling it. Manual and RSS
records can coexist; a record with `rss` uses RSS mode. A manual record must
always have a Boolean `download_pending` value.

Each record must also have a nonempty string `topic`, used to group the PDF's
`name` in the papyrus README. Add `topic` to existing records before enabling
uploads; missing or invalid topics fail the upload instead of omitting records.

If downloading, validation or comparison fails, existing intermediates remain
untouched and the date is not updated. If cleanup or upload fails, the date is
not updated, but deleted intermediates are not automatically restored.
Failed records are logged and cause the invocation
to fail; successful records are skipped on retry. Temporary files are cleaned
after each invocation and before the next one after an interruption. The ARM64
function uses the Lambda runtime's `urllib3` and boto3, not a requests layer.

## PDF preparation

`AlexandriaProcessingStack` uses the download stack's bucket and prepares
uploaded PDFs automatically:

```
downloads bucket -> SQS -> split PDF -> parts bucket -> SQS -> Markdown
                 -> Markdown bucket -> SQS -> chunked Markdown bucket
```

Only object-created events start processing; non-PDF source keys are ignored.
When a PDF is overwritten, events from older versions are skipped rather than
processing them as the replacement.

PDFs are split into parts of at most 25 pages using PyMuPDF. Since conversion
intentionally ignores images, the splitter replaces each part's referenced
image payloads in the temporary source before creating compressed parts; shared
images are replaced only once per invocation. Searchable
text and vector elements are retained, but image content is not extracted.
Parts convert in parallel using PyMuPDF 2.2's `Document.to_markdown` native
text/table extraction, with ML layout analysis and OCR disabled.
Validated conversions are cached for up to 365 days in a separate private,
versioned conversion-cache bucket, outside intermediate cleanup and 60-day
expiry. Cache identity includes the exact PDF-part bytes, PyMuPDF and
pymupdf4llm versions, extraction options, layout mode and a cache-format version.
Splitting avoids generating random PDF document IDs so equivalent parts can
retain identical bytes. This does not change their rendered text or graphics.
On a hit, Convert skips extraction but writes Markdown under the new generation
with the current source and part-version metadata. Stale-generation checks still
apply before publishing, and Chunk rebuilds current provenance normally.
`ConversionCacheHit` and `ConversionCacheMiss` logs show reuse; corrupt entries
log `ConversionCacheInvalid` and are regenerated. Other S3 errors fail explicitly.
Splitting and downloading parts still occur, and byte differences or changed
page boundaries can cause misses even when some text is unchanged.
Only conversions completed after deployment populate the cache; existing
processed PDFs are not automatically backfilled or reprocessed.
Parts created before this change retain their original image payloads; upload a
new PDF version to rebuild them.
This fast path uses line-based table detection to retain text in shaded boxes; it
can render such boxes as tables and can differ from ML layout extraction on
complex page layouts.
The Split worker uses 1 GB of memory, and
conversion concurrency is capped at 10 jobs to keep large uploads from
overwhelming the processing workers.
Each uploaded part can convert and chunk while the splitter prepares later
parts; conversion does not wait for all part uploads.
Markdown is split at headings, paragraphs,
lines and finally characters, aiming for 15,000 characters before provenance
and continuation headings are added. Tables and fenced code blocks remain
together when they fit. Sizes are measured in characters, not tokens.

The download and processing stacks output their bucket names. In each output
bucket, files are grouped under one folder named for the source filename
without its extension. Revision, part and source-key identifiers are in each
filename. For example, `guides/My guide.pdf` produces:

```
parts bucket:    My guide/source-<source-key-hash>__revision-<pdf-hash>__generation-<generation-hash>__part-000001.pdf
Markdown bucket: My guide/source-<source-key-hash>__revision-<pdf-hash>__generation-<generation-hash>__part-000001.md
chunks bucket:   My guide/source-<source-key-hash>__revision-<pdf-hash>__generation-<generation-hash>__part-000001-chunk-000001-<chunk-hash>.md
```

The source-key hash distinguishes same-named PDFs from different paths. The
revision hash is SHA-256 of the PDF bytes; identical PDFs have the same revision
hash. The generation hash is SHA-256 of the source S3 version ID and a unique
split-attempt identifier. The splitter checkpoints each uploaded part and resumes
the same generation after interruption; it schedules a continuation before the
Lambda timeout. A new PDF version starts a fresh generation and clears partial
outputs. Interrupted generations created before checkpointing are restarted once.
Duplicate events for an already-split version reuse its generation. The chunk hash is SHA-256 of the
entire chunk, including provenance.

Parts and Markdown retain the original source key as base64-encoded object
metadata. Each chunk includes the source key, stable part number, document title
and section when available, and chunk position in its text; its metadata
contains the chunk hash. The splitter uses the event ETag to check the downloaded PDF.
Duplicate conversion events reuse Markdown for the same part S3 version rather
than extracting again. Chunking reuses existing content-addressed chunks and
uploads missing chunks using up to 16 concurrent S3 requests. A new split
generation uses new chunk keys even if its text is unchanged.

## Staging and retention

The coordination stack tracks each PDF's generation and completed parts in
DynamoDB. Once splitting has finished and all expected parts have been chunked,
a completion marker under `__completion__/` in the chunks bucket sends a
message to the staging queue. Before publishing, staging checks the recorded
chunk count and sequence for every part; missing chunks fail staging instead
of producing an incomplete manifest. Reprocess the affected Markdown event or
upload the PDF as a new version to regenerate missing chunks, then redrive the
staging message if necessary.
There is no scheduled staging rule. The staging Lambda can also be invoked
manually with `{"source_key": "guides/My guide.pdf"}` after processing finishes.

Staging copies the completed PDF's chunks and then atomically writes
`My guide/source-<source-key-hash>__manifest.json` in the staging bucket. The
manifest identifies the source PDF version, generation, PDF hash and each
chunk's key, S3 version ID and SHA-256 hash. **Read the manifest**, not a bucket
listing: chunks copied during an unsuccessful attempt may remain unreferenced.
Consumers should retrieve each referenced object using its version ID, so a
reader holding an older manifest can still read its chunks until the seven-day
noncurrent-version retention expires; this requires `s3:GetObjectVersion`
permission. For example, a manifest has this shape:

```json
{
  "source_key": "guides/My guide.pdf",
  "source_version": "<PDF S3 version ID>",
  "generation": "<generation hash>",
  "revision": "<PDF SHA-256>",
  "chunks": [
    {"key": "My guide/source-...-chunk-000001-<chunk-hash>.md",
     "version_id": "<staged S3 version ID>", "sha256": "<chunk SHA-256>"}
  ]
}
```

After publishing the new manifest, staging deletes obsolete current chunks for
that PDF, without touching other PDFs. If processing or copying fails, its
previous manifest remains current.

The staging Lambda has a 15-minute timeout. Failed messages retry and may reach
the staging dead-letter queue; monitor and redrive it. Retries reuse
already-copied chunks, but the final pass must finish within the timeout to
publish a manifest.

The pipeline and output buckets have versioning enabled; the batch working
bucket is not versioned. Noncurrent object versions
become eligible for expiration seven days after they become noncurrent; current
objects do not expire under these rules. Deletes create delete markers, and
older versions remain recoverable until the lifecycle policy expires them.
Buckets and queues are retained on stack deletion.

## Transfer and analysis

Writing a staging manifest (`*__manifest.json`) sends an event to the transfer
queue. The transfer Lambda reads that manifest version and ignores the event
if a newer manifest has replaced it. It then queues every listed chunk that
does not already have a current analysis. An analysis is current when the
analyzed object's `source-sha256`, `prompt-sha256` and `model-id` metadata
match the staged chunk, the prompt and the model.

Validated analysis and review results are also kept in a content-addressed
`cache/` prefix for up to 365 days. Cache identity includes the exact source
content, model, prompt and output-token limit; review identity also includes the
exact analyzed draft, chapter title and chunk position. Unchanged chunks can
reuse both completed passes, including review issue results, while changed
chunks still receive the normal analysis and review. Cache entries are private
objects in the versioned analyzed/reviewed bucket; their noncurrent versions
expire after seven days. The cache is populated by successful model results
after deployment; existing results are not backfilled automatically.

For each PDF, complete groups of 100 pending chunks use asynchronous Bedrock
batch inference; the remaining 0–99 use the Flex service tier. Both use the
global cross-Region inference profile `global.amazon.nova-2-lite-v1:0`, the
same prompt and Converse request format, with extended thinking disabled.
The workers read each staged chunk by version ID and verify its SHA-256 hash.
Requests allow up to 32,000 output tokens; truncated responses are rejected.
Up to 50 Flex workers and two batch queue workers run concurrently by default.
Submitted batch jobs run asynchronously for up to 48 hours; the queue checks
their status every five minutes.

The chunk is sent inside `<document>` tags, and the model is told never to
follow instructions inside them. The prompt asks for selective, source-grounded
reference notes for an expert-level guide. It retains material operational and
security details, prerequisites, defaults, limits, exceptions, failure behavior
and representative examples, while removing repetition, navigation and routine
console clicks. It aims for one-third to one-half of typical substantive source
fragments, without a hard limit when important details require more space.
The model keeps source order, uses `###` or deeper headings,
and does not fill in text cut off at chunk boundaries. It drops PDF conversion
artifacts such as running headers, page numbers and picture placeholders. A
chunk with no useful technical content produces only
`> **Technical Content:** None in this section.`
Fragments recognizable as only a table of contents are omitted deterministically
and logged. Flex skips inference for them; batch jobs still submit them to keep
complete groups of 100, but discard the model result after verifying the source.
Mixed or ambiguous fragments continue through normal analysis and review.

The chunk's `> Source:` provenance lines are kept unchanged above the model
output. A Markdown code-fence wrapper around the whole response is removed.
Output is rejected and retried if the response was truncated, had a malformed
wrapper, did not start with a `###` heading, used H1 or H2 headings, or left a
code fence unclosed.
Malformed model responses are retried after a short visibility delay, up to the
existing failure limit; an incomplete response is never published as a success.

Each analysis is written to the analyzed bucket under the staged chunk's key,
with the source hash, source version, prompt hash, model ID and output hash in
its metadata. Very short outputs relative to the input are logged as
`HighCompression` for review.

Source chunks larger than 100,000 UTF-8 bytes are rejected. During review,
analyzed drafts may be up to 256,000 bytes; the staged source retains the
100,000-byte limit. These are byte limits, not exact token counts. Processing
normally caps chunks at 15,000 characters.
Global CRIS can route requests from `us-east-2` to other AWS Regions; review data
residency requirements and any Region-restricting SCP. The account must have
access to Nova 2 Lite and sufficient batch and Flex quotas. AWS lists Nova 2 Lite
batch support in `us-east-2`; the global profile has been used successfully for
batch jobs in this project. A rejection is reported, not silently
switched to a US profile or a different service tier. The Lambda runtime's
bundled boto3 must support Converse `serviceTier` and
`CreateModelInvocationJob` with `modelInvocationType="Converse"`.

### Verification

After the last chunk of a run is analyzed, the verify Lambda checks every chunk
in the current staging manifest. It holds the PDF's coordination lock while it
does so. Verification succeeds only when each chunk has a current analysis. It
then writes `My guide/source-<source-key-hash>__manifest.json` to the analyzed
bucket and deletes obsolete analyses for that PDF only. The analyzed manifest
lists each chunk's key, analyzed version ID, source SHA-256 and output SHA-256,
plus the staging manifest version, model ID and prompt hash. If any chunk is
missing, verification logs `AnalysisIncomplete` and does not write a manifest.

### Review

A verified analyzed manifest starts review. Each reviewed chunk is paired with
its exact staged source version and analyzed version; both hashes are checked
before the model is called. The PDF table record's `name` supplies the chapter
title. A missing record or title fails the review rather than inventing one.

Review uses Nova 2 Lite with medium extended thinking. For each PDF, groups of
100 pending chunks use batch inference and the remainder use Flex, with the
same retries and recovery as analysis. Review allows up to 64,000 output tokens;
reasoning tokens count toward this limit and incur charges. Truncated reviews
are split at safe draft boundaries and retried with Flex; completed parts are
cached so retries do not repeat them. Each split part receives the complete
source for context, so the resulting fragment is flagged for a completeness
and boundary check. An unsplittable fragment retries the model and fails after
the retry limit rather than publishing a truncated response. The model returns a Markdown fragment
and a list of unresolved issues. Fragments are stored under their chunk keys
in the versioned reviewed bucket. Issue reports are stored under `reports/`
in that bucket and referenced by version in the reviewed manifest; issues are
also logged as `ReviewIssues`. The report is for material problems still needing
human intervention, not a record of corrections the editor already made. The
review checks the selective notes against the source and preserves their
conciseness rather than restoring routine navigation, document history,
console clicks or repetitive examples.
When the model reports issues, a second Nova 2 Lite check compares them with the
final Markdown using medium thinking. It clears an issue only when it judges
every part resolved and provides a verbatim excerpt from the final text. If
evidence is not verbatim, the check is retried once; issues still lacking valid
evidence remain flagged for human review. Invalid issue checks are retried once,
then, for multiple issues, retried in two smaller groups. If a group still fails,
its unchecked issues remain flagged for human review and the failure is logged;
flagged output can still be published. Malformed review Markdown or missing
markers is retried as split reviews at safe draft boundaries. For a Flex review
with valid Markdown but no issues section, the worker first makes one Flex
continuation request for the missing section. It preserves the original review,
checks any recovered issues as usual, and falls back to split review if the
continuation is incomplete or malformed. Recovered reviews remain flagged for
human review, even if the continuation reports no issues. The continuation uses
low reasoning and allows at most 16,384 output tokens, including reasoning,
without changing the primary review limit or the reasoning used for issue checks.
Batch reviews with valid Markdown but a missing issues section save their original
response and use the same continuation, avoiding a full primary-review retry.
Recovered results are not written to the primary review cache. This additional
request incurs token charges and does not guarantee a saving.
Successful split reviews are flagged for human completeness and boundary checks.
If a valid split review cannot be produced, the already-validated analyzed draft is retained and
published with a human-review warning rather than sending the chunk to the DLQ.
Cleared issues and their evidence are retained in the versioned report as
`resolved_issues`. The check can still make mistakes.
It uses Flex, including for flagged batch results, and incurs additional
inference charges. Batch results requiring a check are queued for Flex and
verification waits until the check finishes. Both prompts contribute to the
review prompt hash so changing either invalidates cached reviews.
Review also omits recognizable contents-only source fragments, even if an older
draft contains invented text. This conservative check does not detect every
unsupported claim.

#### Bedrock usage logs

The Analyze Lambda writes one `BedrockUsage` log event for each returned
Bedrock response. Events identify the stage (`analysis` or `review`), operation
(`primary`, `issue_check`, `issue_repair` or `split_repair`), service tier,
model, reasoning effort, output-token limit, stop reason and input/output/total
token counts.
`source_id` is a stable hash for grouping calls from the same PDF without
logging its name or content. Batch responses are logged when their results are
read. `BedrockUsageMissing` means the response did not contain usage data;
`ModelCacheHit` events show calls avoided by cached results. These logs report
tokens, not dollars. Configure an AWS Budget filtered to Amazon Bedrock for
actual and forecast spending alerts. Budgets are not a real-time spending cap;
to stop new Flex analysis calls, disable the analyze queue trigger as described
in [Running manually](#running-manually).

In CloudWatch Logs Insights, select the Analyze Lambda log group and run:

```text
fields @timestamp, @message
| filter @message like /BedrockUsage stage=/
| parse @message /BedrockUsage stage=(?<stage>\S+) operation=(?<operation>\S+) source_id=(?<source_id>\S+) model_id=(?<model_id>\S+) service_tier=(?<service_tier>\S+) reasoning_effort=(?<reasoning_effort>\S+) max_output_tokens=(?<max_output_tokens>\S+) input_tokens=(?<input_tokens>\S+) output_tokens=(?<output_tokens>\S+) total_tokens=(?<total_tokens>\S+)/
| stats count(*) as calls, sum(input_tokens) as input_tokens, sum(output_tokens) as output_tokens, sum(total_tokens) as total_tokens by source_id, stage, operation, service_tier, reasoning_effort
| sort source_id, stage, operation
```

The review verifier publishes its manifest only after every chunk has a current
review. It retains the staging and analyzed manifest versions, chapter title,
reviewed chunk versions, hashes and report versions. Repeated verification does
not republish an unchanged manifest. A missing or failed review
prevents publication; monitor the review queues, dead-letter queues and logs.
Automated review can still miss mistakes, and it cannot recover content absent
from PDF extraction.

Existing analyzed manifests do not generate events when review is deployed. To
start review for an existing PDF, invoke the review stack's
`TransferFunctionName` output with `{"source_key": "guides/My guide.pdf"}`.

### Assembled output

The output bucket is named `alexandria-output-<account-id>-<region>` and is
also returned as the `OutputBucketName` stack output. Each PDF is assembled as
`<source PDF key>.md`: for example, `guides/My guide.pdf.md`. A project with S3
read access can reference that bucket and key directly.

Publishing a verified reviewed manifest starts assembly through SQS. The
assembler reads its exact reviewed chunk versions, verifies their hashes, sorts
by part and chunk number, and adds one chapter heading using the PDF's `name`.
Chunks and their exact-version issue reports are fetched in groups of at most
16 concurrent workers, bounding buffered results while preserving output order
and sequential review numbering. Fetch or validation failures abort assembly
without replacing the previous output.
For each reported issue, numbered `Review N starts` and `Review N ends`
GitHub warning alerts surround the paragraph containing the model's unique exact
quote, with the issue text at the start. The markers, quoted excerpt and ordinary
prose paragraphs are highlighted with `<mark>`; complex Markdown is left intact
to avoid breaking lists, tables, links or code. If the quote is missing,
ambiguous, or in a code block or table, the markers surround the entire fragment
instead. GitHub renders the warning and highlight in yellow; other Markdown
renderers may display them differently.
It skips superseded staging, analyzed and reviewed manifests and preserves the
previous output if assembly fails. Output objects are versioned; noncurrent
versions expire after seven days. The Lambda has a 15-minute timeout and 10 GiB
of temporary storage. Monitor the output dead-letter queue and redrive failed
messages.

Deployment does not generate events for existing manifests. To assemble an
already verified PDF, invoke the output function named in the
`OutputFunctionName` stack output:

```sh
aws lambda invoke --region us-east-2 \
  --function-name <OutputFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_key": "guides/My guide.pdf"}' /dev/stdout
```

### GitHub upload

`AlexandriaUploadStack` creates the upload Lambda and a Secrets Manager
secret named `alexandria/github-token` with the plaintext placeholder `<EMPTY>`.
After deployment, manually replace `<EMPTY>` with your GitHub token as the
secret's **plaintext value**, not a JSON object. Uploads fail explicitly until
the placeholder is replaced. Use a
fine-grained token with access to `lostmedium/papyrus` and repository **Contents:
read and write** permission. The `GitHubTokenSecretArn` stack output identifies
the secret. No token value is generated or stored in CDK.

An output bucket object-created event for `.md` files directly invokes the
upload Lambda. It reads the event's exact S3 version and skips superseded
versions. The repository path preserves the output key: `iam-ug.pdf.md` becomes
`scrolls/iam-ug.pdf.md`, and `guides/My guide.pdf.md` becomes
`scrolls/guides/My guide.pdf.md`. Uploads use the repository's default branch.

Each invocation queries every page of the `pdf` table's `PDF#` partition with
sort keys beginning `PDF#`; it never scans, and its table permission allows only
`dynamodb:Query`. The generated `README.md` has one heading per distinct `topic`,
alphabetically sorted, with each topic's `name` values alphabetically sorted as
bulleted links to `scrolls/<fname>.md`. Sorting is case-insensitive, with
deterministic ties. All PDF records are included, even if their output has not
yet been uploaded. README content is compared with the repository's existing
bytes and committed only when different. Unchanged chapter files are also
skipped.

The Lambda runs one invocation at a time to prevent competing upload commits.
GitHub server errors during a write are retried up to three times with backoff.
Before retrying, the Lambda checks whether the write already succeeded and
stops if another change was made to the file.
Failed asynchronous events retry twice, with an event age limit of six hours;
exhausted or expired events go to the retained upload dead-letter queue.
Populate the secret before producing output, and monitor the queue identified
by `UploadDeadLetterQueueUrl`. Missing metadata, GitHub authorization errors,
rate limits and update conflicts fail explicitly. Deployment does not upload
existing objects; to retry one, invoke `UploadFunctionName` with its S3
object-created event, including bucket name, URL-encoded key and `versionId`.

### Running manually

Both Lambdas accept the PDF's source key. This resumes from the staging bucket
without downloading or reprocessing the PDF:

```sh
aws lambda invoke --region us-east-2 \
  --function-name <TransferFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_key": "guides/My guide.pdf"}' /dev/stdout

aws lambda invoke --region us-east-2 \
  --function-name <VerifyFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_key": "guides/My guide.pdf"}' /dev/stdout
```

Transfer preserves its original routing for a manifest and reuses current
analyses. Changing the prompt or the model makes existing analyses out of date.
The function names are stack outputs.

Throttling and temporary Bedrock errors return the message to the queue after
60 seconds, for up to 60 attempts. Other analysis failures, such as truncated
or invalid output, get 3 attempts so failing model calls do not keep billing.
When either limit is reached, the analyze Lambda records the chunk for recovery,
moves the message to the analyze dead-letter queue and counts it as settled.
Verification logs `AnalysisIncomplete` and automatically retries recorded
failures once per manifest. If recovery also fails, investigate the errors and
manually retry the remaining records by invoking Transfer with the PDF's source
key. The queue's own limit of 100 receives is only a backstop.

If analysis or review is content-filtered, the original staged chunk is carried
through without further model calls and published in a fenced block with a
human-review warning. It is extracted source, not analyzed or reviewed notes.
Ensure you have the rights to reproduce the source in the output.

Batch record errors and missing results are also recorded in the batch bucket.
Verification reports incomplete manifests without publishing them and retries
failed batch records in complete groups of 100, using Flex for the remainder:

```sh
aws lambda invoke --region us-east-2 \
  --function-name <TransferFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_key":"guides/My guide.pdf"}' /dev/stdout
```

For a batch-specific retry, use a higher `attempt` after the previous retry
finishes:

```sh
aws lambda invoke --region us-east-2 \
  --function-name <TransferFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"retry_batch":"guides/My guide.pdf","attempt":1}' /dev/stdout
```

The response reports queued, batch and Flex counts. Repeating the same attempt
uses the same batch job identifiers; if that retry fails, use a higher `attempt`
number. Wait for a retry to finish before
starting another. Tracking records expire after 30 days, and recovery requires
at least 48 hours of remaining tracking lifetime. Transfer queues retain
messages for 14 days; if queued work expires, invoke transfer again before
tracking expires. Monitor the transfer,
analyze, batch and verify dead-letter queues and logs. The retained batch bucket
contains internal inputs, outputs, routes and recovery records; do not delete
them while work or recovery is pending.

Current objects in the parts, Markdown, chunks and Batch buckets expire after
60 days, providing a buffer beyond the 14-day queue and 30-day tracking
lifetimes. In the versioned processing buckets, expired objects become
noncurrent and those versions expire after another 7 days. The policy also
applies to existing objects: deploying it makes objects already older than
60 days eligible for expiry. Finish retries and DLQ recovery before that
deadline; it is not extended by reading an object or redriving a message.
Staged sources, analyzed/reviewed results, caches and published output retain
their existing policies.

To pause Flex analysis, disable the analyze queue trigger. Batch jobs continue
independently; disabling their queue trigger does not cancel submitted jobs.
Messages wait in the queue until it is re-enabled:

```sh
FUNCTION=$(aws cloudformation describe-stack-resources --region us-east-2 \
  --stack-name AlexandriaTransferStack \
  --query "StackResources[?starts_with(LogicalResourceId,'AnalyzeFunction') && ResourceType=='AWS::Lambda::Function'].PhysicalResourceId" \
  --output text)
UUID=$(aws lambda list-event-source-mappings --region us-east-2 \
  --function-name "$FUNCTION" --query "EventSourceMappings[0].UUID" --output text)
aws lambda update-event-source-mapping --region us-east-2 --uuid "$UUID" --no-enabled
```

Use `--enabled` to resume.

### Concurrency

Set the number of concurrent Flex analyses at deploy time; the default is 50:

```sh
cdk deploy AlexandriaTransferStack -c analyzeConcurrency=100
```

Set concurrency according to the account's Nova 2 Lite request and token
quotas and other callers sharing them. Flex throttling is retried through SQS;
batch inference has separate quotas. Lambda concurrency also counts against
the account's concurrency limit.

Each PDF processing function has a 15-minute timeout and 10 GiB
temporary storage. Split has 10 GiB memory; Convert and Chunk have 4 GiB.
Large or complex PDFs can still exceed these limits,
including during splitting or conversion of a 25-page part. Image-only PDFs
may not yield usable text; empty extraction fails rather than producing an empty
chunk. Partial results may already be present when a stage fails; the presence
of a chunk alone does not prove that the entire PDF finished. Temporary working
files are cleaned after each operation and after an interrupted invocation when
processing resumes.

Split, Convert and Chunk log `ProcessingUsage` for each invocation, including
duration, configured memory, process peak resident memory and sampled `/tmp`
filesystem usage. Temporary-storage usage is sampled once per second and at
sampler startup/shutdown, so short-lived peaks can be missed. It includes all
used space on the temporary filesystem, not just the current operation's files.
Process peak memory is a high-water mark for the warm process, not an isolated
per-invocation measurement. Compare it with Lambda's `REPORT` duration, billed
duration and max-memory-used fields. Timeouts or process termination can prevent
the custom log from being written; inspect `REPORT` and error logs too.

Select the Split, Convert and Chunk log groups in CloudWatch Logs Insights:

```text
fields @timestamp, @message
| filter @message like /ProcessingUsage stage=/
| parse @message /ProcessingUsage stage=(?<stage>\S+) request_id=(?<request_id>\S+) duration_ms=(?<duration_ms>\S+) memory_limit_mb=(?<memory_limit_mb>\S+) process_peak_memory_mb=(?<process_peak_memory_mb>\S+) tmp_peak_used_mb=(?<tmp_peak_used_mb>\S+)/
| stats count(*) as invocations, pct(duration_ms, 95) as p95_duration_ms, max(process_peak_memory_mb) as peak_memory_mb, max(tmp_peak_used_mb) as sampled_peak_tmp_mb by stage, memory_limit_mb
```

Measure representative PDFs before testing smaller allocations. Compare billed
duration as well as memory, preserve headroom for larger PDFs and temporary
storage peaks, and check output quality and retries. Memory and temporary-storage
allocations are unchanged by this instrumentation.

Each processing and staging queue retains messages for 14 days, uses a 90-minute
visibility timeout, and sends messages to its own dead-letter queue after 100
unsuccessful receives. Processing messages encountering a busy lease or a split
that is still being initialized retry after 30 seconds using SQS partial batch
failures, rather than waiting for the normal 90-minute visibility timeout.
Output messages also defer for 30 seconds when the source lease is busy.
Unexpected processing errors also use SQS partial batch failures and retry after
the configured `RETRY_VISIBILITY` (60 seconds by default; 300 seconds for batch
analysis). Configured failure limits move repeated failures to their dead-letter
queues; the queue's 100-receive limit remains a backstop.
Monitor all queues, dead-letter queues and Lambda logs;
there are no configured alerts. Investigate and redrive failed messages before
they expire.

Downloads, split initialization, output publication and staging use a per-source
DynamoDB lease. Splitting also uses a separate per-source split lease to exclude
duplicate splitters, but releases the source lease while downloading and preparing
parts, acquiring it again for each upload and the final ready transition.
The splitter waits up to 30 seconds for the source lease at these transitions;
if it remains busy, the split message is deferred and the next attempt resumes
the current checkpoint.
Completion is checked both by the last chunk and by the splitter, so parts that
finish chunking before the splitter marks the generation ready cannot cause premature or missed
staging. Conversion uses a separate per-part lease during extraction, then briefly
acquires the source lease and rechecks the current generation before publishing.
Markdown chunk preparation also runs outside the source lease; chunk publication
and completion markers remain protected. Replacements do not wait for old
extractions, and old results cannot be published after cleanup.
A busy lease causes the message or download to retry. An interrupted
invocation can hold a new lease for up to 16 minutes (existing leases from an older
deployment can still last 31 minutes). The download function clears
old outputs before downloading; the splitter also clears old outputs before
processing a new version, including a manual upload. Old queued events are
ignored. A failed download leaves the prior staging manifest intact, while the
old PDF version is blocked from being processed as a new update.

Install the processing dependencies and run the tests in the Python 3.14
environment:

```sh
python -m pip install -r processing/requirements.txt
python -m unittest discover -s tests
```

## Data flow

```mermaid
flowchart TD
  A[PDF catalog table and RSS feeds or manual requests] --> B[Download Lambda]
  B -->|PDF hash unchanged| UN[Advance RSS date or clear manual request]
  B -->|PDF bytes changed| CL[Cleanup current parts, Markdown and chunks]
  CL --> C[(Downloads bucket: PDFs)]
    C -->|S3 event and SQS| D[Split PDF]
    D --> E[(Parts bucket: PDF parts)]
    E -->|S3 event and SQS| F[Convert to Markdown; cache hit skips extraction]
    F -. Validated conversion reuse .-> FC[(Conversion cache bucket)]
    FC -. Content-addressed lookup .-> F
    F --> G[(Markdown bucket)]
    G -->|S3 event and SQS| H[Chunk Markdown]
    H --> I[(Chunks bucket)]
    I -->|Completion marker and SQS| J[Stage completed PDF]
    J --> K[(Staging bucket: chunks and manifest)]
    K -->|Manifest event and SQS| L[Transfer: select pending chunks]
    L -. Existing result or exact cache hit skips inference .-> T
    L -->|Complete groups of 100| M[Batch queue and worker]
    M --> N[(Batch bucket: input JSONL)]
    N --> O[Bedrock Nova 2 Lite: batch]
    O --> P[(Batch bucket: raw output)]
    P --> Q[Validate and save results]
    L -->|Remaining 0–99| R[Flex queue and worker]
    R --> S[Bedrock Nova 2 Lite: Flex]
    S --> Q
    Q --> T[(Analyzed bucket: chunks and analysis cache)]
    T --> U[Verify all manifest chunks]
    U -->|Complete| V[(Analyzed bucket: verified manifest)]
    V -->|Manifest event and SQS| Y[Review: select pending chunks and staged source]
    K -->|Version-pinned source chunks| Y
    Y -. Exact review cache hit skips inference .-> RC
    Y -->|Complete groups of 100| RB[Review batch queue and worker]
    RB --> RI[(Review batch bucket: input JSONL)]
    RI --> RM[Bedrock Nova 2 Lite: batch, medium thinking]
    RM --> RO[(Review batch bucket: raw output)]
    RO --> RV[Validate and save reviews and reports]
    Y -->|Remaining 0–99| RF[Review Flex queue and worker]
    RF --> RN[Bedrock Nova 2 Lite: Flex, medium thinking]
    RN --> RV
    RV -->|Truncated: split and retry with Flex| RF
    RV -->|Missing issues: continue with low thinking| RLOW[Nova 2 Lite Flex continuation: low thinking]
    RLOW --> RV
    RV -->|Reported issues| RIC[Issue-resolution check: Flex, medium thinking]
    RIC --> RC[(Reviewed bucket: chunks, reports and review cache)]
    RV -->|No issues to check| RC
    RC -. Exact review cache hit skips inference .-> RV
    RC --> RU[Verify all manifest chunks]
    RU -->|Complete| Z[(Reviewed bucket: verified manifest)]
    Z -->|Manifest event and SQS| W[Assemble chunks in order]
    W --> X[(Output bucket: complete Markdown)]
    X -->|S3 object-created event| UP[Upload Lambda]
    PT[(PDF catalog table: Query only)] --> UP
    GS[(GitHub token secret)] --> UP
    UP --> GH[Papyrus: scrolls and topic README]
    TR[(DynamoDB tracking: generations, leases, parts and model runs)]
    D -. generation and lease state .-> TR
    H -. completed-part state .-> TR
    J -. readiness checks .-> TR
    L -. analysis and review run state .-> TR
```

The analyzed bucket contains the Nova-edited chunks under their staged keys.
The reviewed bucket contains reviewed chunks and issue reports. The output
bucket contains the assembled chapters.