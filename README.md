# HLS LPDAAC Reconciliation

## Development

HLS LPDAAC Reconciliation is an AWS CloudFormation stack deployed via the AWS
CDK to the HLS account in MCP.  As such, deployment occurs only via GitHub
Workflows.

For local development work, you must have `uv` installed.

If you want to be able to resolve dependency package references in a REPL or an
IDE, run the following command to create a development virtual environment in
the directory `.venv`:

```plain
uv sync
```

Please also install the configured pre-commit hooks:

```plain
uv run pre-commit install --install-hooks
```

You may then select this virtual environment within your IDE in order to resolve
references, or run the following to resolve references within a REPL:

```plain
source .venv/bin/activate
```

To run unit tests, run the following:

```plain
make unit-tests
```

To run integration tests, you must have active AWS credentials.  To obtain
AWS short-term access keys:

- Connect to the NASA VPN.
- Login to [NASA's MCP portal](https://login.mcp.nasa.gov/login).
- From the IMPACT-HLS project, generate short-term access keys (either set
  environment variables or add an AWS profile, whichever you prefer).

Set the following environment variables:

- `HLS_LPDAAC_STACK`: A unique value, such as a username or unique nickname,
  which will be used as a prefix for your integration tests stack.
- `HLS_LPDAAC_NOTIFICATION_EMAIL_ADDRESS`: Your email address, so you can
  receive email notifications during the integration test for handling
  reconciliation report responses.

  **NOTE:** Each time you deploy your integration test stack, either initially
  or after recreating it after destroying it, you will receive an email
  requesting that you confirm subscription to the response topic that is part of
  the integration tests resources stack.  You must confirm the subscription in
  order to receive the notification email that will be generated during test
  execution.  When you destroy your integration test stack, the subscription
  will be removed.

At this point, you may disconnect from the NASA VPN and run the following to
deploy your own integration tests stack:

```plain
make deploy-it
```

To run integration tests, use the following command, which will use your
deployed integration tests stack:

```plain
make integration-tests
```

**NOTE:** There is one manual check that you must perform.  In addition to
confirming the email subscription noted above (as part of the deployment of your
integration tests resources), once you run the integration tests, you must
confirm that you receive an email notification.  If you do _not_ receive an
email (check your spam folder), this indicates a test failure.

Redeploy your integration tests stack as many times as necessary while
developing and running integration tests.

When you're finished, cleanup your integration tests stack with the following
command:

```plain
make destroy-it
```

Finally, when opening or updating (synchronizing) a Pull Request, GitHub will
trigger the same deploy/run/destroy cycle for integration tests, and will
automatically use your public GitHub email address as the value of the
`HLS_LPDAAC_NOTIFICATION_EMAIL_ADDRESS` environment variable, so there is no
need to set this variable in the GitHub repository's `dev` environment.  It is
set only in the `prod` environment.

## Inventory Report Format

An inventory report (`.rpt` file) lists every HLS file whose S3 last modified
date falls on a single day, for a single HLS product.  It is generated daily
from the S3 inventory of the HLS forward bucket and written to:

```plain
s3://<inventory reports bucket>/reconciliation_reports/YYYYDDD/HLS_reconcile_YYYYDDD_<PRODUCT>_<VERSION>.rpt
```

where:
- `YYYYDDD` is the year and day of year of the last modified date
- `<PRODUCT>` is one of `L30`, `L30_VI`, `M30`, `S30`, or `S30_VI`
- `<VERSION>` is the HLS product version (e.g., `2.0`).

For example, `HLS_reconcile_2026336_S30_VI_2.0.rpt` covers `HLSS30_VI` files
last modified on 2026-12-02.  LP DAAC requires only that the name end in `.rpt`.
The rest of the name is for our own bookkeeping.  No report is written for a
product with no files on that day.

The file is a CSV file with no header row and CRLF line endings.  Each row
describes one file and has these columns, in order:

| Column          | Description                                                | Example                                         |
| --------------- | ---------------------------------------------------------- | ----------------------------------------------- |
| `short_name`    | Collection short name: `HLS` followed by the product (*)   | `HLSS30_VI`                                     |
| `version`       | Product version, without the `v` prefix                    | `2.0`                                           |
| `granule_id`    | Granule ID: the filename through the version number        | `HLS-VI.S30.T01KAU.2026334T220921.v2.0`         |
| `filename`      | Basename of the file, including its extension              | `HLS-VI.S30.T01KAU.2026334T220921.v2.0.EVI.tif` |
| `size`          | File size in bytes                                         | `282708`                                        |
| `last_modified` | S3 last modified time (UTC), as `YYYY-MM-DDTHH:mm:ss.SSSZ` | `2026-12-02T00:23:51.000Z`                      |
| `checksum`      | Always `NA`                                                | `NA`                                            |

(*) Except `M30`, whose collection short name is `HLSM30_VI`.

For example:

```plain
HLSS30_VI,2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0.EVI.tif,282708,2026-12-02T00:23:51.000Z,NA
HLSS30_VI,2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0.MSAVI.tif,279190,2026-12-02T00:23:52.000Z,NA
HLSS30_VI,2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0.cmr.xml,9645,2026-12-02T00:23:51.000Z,NA
HLSS30_VI,2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0.jpg,22463,2026-12-02T00:23:52.000Z,NA
HLSS30_VI,2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0,HLS-VI.S30.T01KAU.2026334T220921.v2.0_stac.json,4523,2026-12-02T00:23:52.000Z,NA
```

Only files under `<PRODUCT>/data/` ending in `.tif`, `.jpg`, `.xml`, or
`stac.json` are included.  Rows are sorted by S3 key, so all files of a granule
are adjacent, as LP DAAC expects.

Once a report is written, the request Lambda function publishes its S3 URI to
LP DAAC's SNS topic as `{"report": {"uri": "s3://..."}}` (see
[Pausing Reconciliation Requests to LP DAAC](#pausing-reconciliation-requests-to-lp-daac)).

## Manually Generating an Inventory Report

Although inventory reports are generated automatically, there may be a need to
manually generate a report for a specific date and/or specific products.

This can be done via the command line via the
[GitHub CLI](https://cli.github.com/), which you must install, if you haven't
already done so, as follows:

```plain
gh workflow run inventory.yml [-f last-modified-date=LAST_MOD_DATE] [-f products=PRODUCTS] [-f dry-run=DRY_RUN]
```

where:

- `LAST_MOD_DATE` selects all files with the specified last modified date for
  inclusion in the generated report(s).  It may be formatted as either
  `YYYY-MM-DD` or as `YYYYDDD` (no dash), where `DDD` is the day of year.  If
  not specified, this defaults to 2 days prior to the current date.
- `PRODUCTS` is a comma-separated list of products to generate reports for,
  defaulting to all products (L30,L30_VI,M30,S30,S30_VI), if not specified.
- `DRY_RUN` must be either `true` or `false`.  If `true`, the Lambda function
  that generates reports will be invoked with an invocation type of `DryRun`
  rather than `Event`, meaning that the command will be visible in the GitHub
  workflow logs, but the function will not be executed.  If not specified, this
  defaults to `false`, meaning that the function will be invoked with an
  invocation type of `Event`.

## Pausing Reconciliation Requests to LP DAAC

LP DAAC may occasionally ask us to pause sending reconciliation requests (for
example, during a maintenance window).  Pausing stops only the sending of
requests: inventory reports continue to be generated daily.

When an inventory report (`.rpt`) is written, an S3 notification is delivered
to a queue owned by this stack, which the request Lambda function consumes
through an SQS event source mapping.  While the mapping is disabled,
notifications accumulate in the queue and are sent to LP DAAC once it is
re-enabled.  The queue retains messages for 14 days, so reports generated more
than 14 days before resuming are dropped and must be resent manually.  Messages
that fail 3 times are moved to a dead-letter queue.

The `HLS_LPDAAC_PAUSED` variable of the GitHub environment (`dev` or `prod`)
is the single source of truth for whether requests are paused.  Every deploy,
manual or automatic, reads it, so a merge to `main` or a published release
during a pause keeps requests paused.

`HLS_LPDAAC_PAUSED` must be `true` or `false` (`1`/`0` and `yes`/`no` are also
accepted); any other value fails the deploy.

To pause, set the variable on the affected environment and redeploy.  A manual
deploy to `prod` must run from a release tag, so that it redeploys the latest
release:

```plain
gh variable set HLS_LPDAAC_PAUSED --env prod --body true
gh workflow run main.yml --ref "$(gh release view --json tagName -q .tagName)" -f environment=prod
```

Resume only after LP DAAC has caught up on the granule notifications held back
during the pause.  An LP DAAC outage usually also pauses
[hls-lpdaac](https://github.com/NASA-IMPACT/hls-lpdaac), which queues granule
notifications the same way.  If reconciliation requests are sent before LP DAAC
has ingested that backlog, LP DAAC reports the not-yet-ingested granules as
discrepancies, and the response handler triggers a duplicate notification for
each of them.  Resume in this order:

1. Resume hls-lpdaac (both the forward and historical stacks).
2. Wait until the hls-lpdaac notification queues are empty, i.e., both
   `ApproximateNumberOfMessages` and `ApproximateNumberOfMessagesNotVisible`
   are `0`:

   ```plain
   aws sqs get-queue-attributes \
       --queue-url <hls-lpdaac notification queue URL> \
       --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible
   ```

   An empty queue means the notifications were delivered, not ingested, so
   allow time for LP DAAC to finish ingesting them before the next step.

3. Resume reconciliation requests (below).

To resume, set it back to `false` (or delete it) and redeploy:

```plain
gh variable set HLS_LPDAAC_PAUSED --env prod --body false
gh workflow run main.yml --ref "$(gh release view --json tagName -q .tagName)" -f environment=prod
```

For `dev`, use `--env dev` and `-f environment=dev`, which deploys `main`.

The deploy workflow's run summary reports whether requests are paused.  Do not
enable or disable the event source mapping in the AWS console, because the
deployed stack would no longer match `HLS_LPDAAC_PAUSED`.
