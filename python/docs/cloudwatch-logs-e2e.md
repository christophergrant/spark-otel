# CloudWatch Logs E2E Setup From a Repo Zip

This guide starts from a zip of this repository and ends with a Databricks
Serverless job writing normal Python `logging` records to Amazon CloudWatch
Logs through the OTLP HTTP endpoint.

The path here is logs-only:

- CloudWatch Logs receives OTLP log records.
- The Databricks runtime never receives AWS access keys.
- The Serverless base environment installs two wheels:
  - `pyspark-otel`
  - a small startup wheel with the CloudWatch destination baked in

## Prerequisites

You need:

- AWS CLI authenticated to the target AWS account.
- Databricks CLI authenticated to the target workspace.
- A Databricks workspace, CloudWatch log group, and S3 bucket in the same AWS
  region.
- Permission to create IAM roles and policies in AWS.
- Permission to create Unity Catalog service credentials, storage credentials,
  external locations, catalogs, schemas, and volumes in Databricks.
- The Databricks Unity Catalog master role ARN for the metastore.
- The Databricks account ID. On AWS this is the external ID used in the trust
  policy.

The service credential name is not secret. Do not put AWS access keys, tokens,
or client secrets in the wheel, notebook, job parameters, or Spark config.

## 1. Unzip and Set Variables

Unzip the repo and move to the Python package root:

```bash
unzip otel-listener.zip
cd otel-listener/python
```

Use one unique suffix per dry run so resource creation is repeatable:

```bash
export AWS_PROFILE=<aws-profile>
export DATABRICKS_PROFILE=<databricks-workspace-profile>
export AWS_REGION=us-west-2
export AWS_ACCOUNT_ID=$(aws sts get-caller-identity \
  --profile "$AWS_PROFILE" \
  --query Account \
  --output text)

export DATABRICKS_ACCOUNT_ID=<databricks-account-id>
export DATABRICKS_UC_MASTER_ROLE_ARN=<unity-catalog-master-role-arn>
export RUN_ID=$(date +%Y%m%d%H%M%S)

export CW_ROLE_NAME="pyspark-otel-cw-logs-${RUN_ID}"
export CW_SERVICE_CREDENTIAL="pyspark_otel_cw_logs_${RUN_ID}"
export CW_LOG_GROUP="/databricks/pyspark-otel/e2e-guide"
export CW_LOG_STREAM="startup-wheel-${RUN_ID}"

export STORAGE_ROLE_NAME="pyspark-otel-uc-storage-${RUN_ID}"
export UC_STORAGE_CREDENTIAL="pyspark_otel_uc_storage_${RUN_ID}"
export S3_BUCKET="pyspark-otel-cw-${AWS_ACCOUNT_ID}-${AWS_REGION}-${RUN_ID}"
export EXTERNAL_LOCATION="pyspark_otel_${RUN_ID}_el"
export CATALOG="pyspark_otel_${RUN_ID}"
export ARTIFACT_SCHEMA="otel_release_gate_artifacts"
export ARTIFACT_VOLUME="wheels"
export ARTIFACT_VOLUME_PATH="/Volumes/${CATALOG}/${ARTIFACT_SCHEMA}/${ARTIFACT_VOLUME}"
```

Verify both CLIs before creating anything:

```bash
aws sts get-caller-identity --profile "$AWS_PROFILE"
databricks current-user me --profile "$DATABRICKS_PROFILE"
```

## 2. Create the CloudWatch Service Role

Create the IAM trust policy. The external ID is the Databricks account ID.

```bash
cat > /tmp/pyspark-otel-cw-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "${DATABRICKS_UC_MASTER_ROLE_ARN}"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "${DATABRICKS_ACCOUNT_ID}"
        }
      }
    }
  ]
}
EOF

aws iam create-role \
  --profile "$AWS_PROFILE" \
  --role-name "$CW_ROLE_NAME" \
  --assume-role-policy-document file:///tmp/pyspark-otel-cw-trust.json

export CW_ROLE_ARN=$(aws iam get-role \
  --profile "$AWS_PROFILE" \
  --role-name "$CW_ROLE_NAME" \
  --query 'Role.Arn' \
  --output text)
```

Service credential roles should also be self-assuming. Add that trust statement
after the role ARN is known:

```bash
cat > /tmp/pyspark-otel-cw-self-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "${DATABRICKS_UC_MASTER_ROLE_ARN}"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "${DATABRICKS_ACCOUNT_ID}"
        }
      }
    },
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "${CW_ROLE_ARN}"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOF

aws iam update-assume-role-policy \
  --profile "$AWS_PROFILE" \
  --role-name "$CW_ROLE_NAME" \
  --policy-document file:///tmp/pyspark-otel-cw-self-trust.json
```

Attach the CloudWatch Logs permissions plus self-assume permission. For a
production deployment, narrow `Resource` to the target log group ARN if the
customer does not want wildcard CloudWatch Logs access.

```bash
cat > /tmp/pyspark-otel-cw-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:DescribeLogGroups",
        "logs:DescribeLogStreams",
        "logs:FilterLogEvents",
        "logs:GetLogEvents",
        "logs:PutLogEvents",
        "logs:PutOpenTelemetryLogs"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "${CW_ROLE_ARN}"
    }
  ]
}
EOF

aws iam put-role-policy \
  --profile "$AWS_PROFILE" \
  --role-name "$CW_ROLE_NAME" \
  --policy-name pyspark-otel-cloudwatch-logs \
  --policy-document file:///tmp/pyspark-otel-cw-policy.json
```

Create and validate the Databricks service credential:

```bash
databricks credentials create-credential \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"name\":\"${CW_SERVICE_CREDENTIAL}\",\"purpose\":\"SERVICE\",\"aws_iam_role\":{\"role_arn\":\"${CW_ROLE_ARN}\"}}"

databricks credentials validate-credential \
  --profile "$DATABRICKS_PROFILE" \
  --credential-name "$CW_SERVICE_CREDENTIAL" \
  --purpose SERVICE
```

The user or service principal running the workload needs `ACCESS` on this
service credential.

## 3. Create the UC Storage Credential and Artifact Volume

The UC volume stores the wheels used by the Serverless base environment. Create
the S3 bucket in the same AWS region as the Databricks workspace and
CloudWatch Logs.

```bash
if [ "$AWS_REGION" = "us-east-1" ]; then
  aws s3api create-bucket \
    --profile "$AWS_PROFILE" \
    --bucket "$S3_BUCKET" \
    --region "$AWS_REGION"
else
  aws s3api create-bucket \
    --profile "$AWS_PROFILE" \
    --bucket "$S3_BUCKET" \
    --region "$AWS_REGION" \
    --create-bucket-configuration LocationConstraint="$AWS_REGION"
fi

aws s3api put-public-access-block \
  --profile "$AWS_PROFILE" \
  --bucket "$S3_BUCKET" \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```

Create the storage role with the same Databricks trust policy shape:

```bash
aws iam create-role \
  --profile "$AWS_PROFILE" \
  --role-name "$STORAGE_ROLE_NAME" \
  --assume-role-policy-document file:///tmp/pyspark-otel-cw-trust.json

export STORAGE_ROLE_ARN=$(aws iam get-role \
  --profile "$AWS_PROFILE" \
  --role-name "$STORAGE_ROLE_NAME" \
  --query 'Role.Arn' \
  --output text)
```

UC storage roles must also be self-assuming. Add that trust statement after the
role ARN is known:

```bash
cat > /tmp/pyspark-otel-storage-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "${DATABRICKS_UC_MASTER_ROLE_ARN}"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "${DATABRICKS_ACCOUNT_ID}"
        }
      }
    },
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "${STORAGE_ROLE_ARN}"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOF

aws iam update-assume-role-policy \
  --profile "$AWS_PROFILE" \
  --role-name "$STORAGE_ROLE_NAME" \
  --policy-document file:///tmp/pyspark-otel-storage-trust.json
```

Attach S3 permissions for the bucket plus self-assume permission for the role:

```bash
cat > /tmp/pyspark-otel-storage-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET}"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:AbortMultipartUpload",
        "s3:DeleteObject",
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:ListMultipartUploadParts",
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET}/*"
    },
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "${STORAGE_ROLE_ARN}"
    }
  ]
}
EOF

aws iam put-role-policy \
  --profile "$AWS_PROFILE" \
  --role-name "$STORAGE_ROLE_NAME" \
  --policy-name pyspark-otel-uc-storage \
  --policy-document file:///tmp/pyspark-otel-storage-policy.json
```

Create and validate the UC storage credential:

```bash
databricks credentials create-credential \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"name\":\"${UC_STORAGE_CREDENTIAL}\",\"purpose\":\"STORAGE\",\"aws_iam_role\":{\"role_arn\":\"${STORAGE_ROLE_ARN}\"}}"

databricks credentials validate-credential \
  --profile "$DATABRICKS_PROFILE" \
  --credential-name "$UC_STORAGE_CREDENTIAL" \
  --purpose STORAGE \
  --url "s3://${S3_BUCKET}/"
```

Create the external location and managed artifact volume:

```bash
databricks external-locations create \
  --profile "$DATABRICKS_PROFILE" \
  "$EXTERNAL_LOCATION" \
  "s3://${S3_BUCKET}/" \
  "$UC_STORAGE_CREDENTIAL"

databricks catalogs create "$CATALOG" \
  --profile "$DATABRICKS_PROFILE" \
  --storage-root "s3://${S3_BUCKET}/catalog"

databricks schemas create "$ARTIFACT_SCHEMA" "$CATALOG" \
  --profile "$DATABRICKS_PROFILE"

databricks volumes create "$CATALOG" "$ARTIFACT_SCHEMA" "$ARTIFACT_VOLUME" MANAGED \
  --profile "$DATABRICKS_PROFILE"
```

The runner principal needs:

- `ACCESS` on the CloudWatch service credential.
- `USE CATALOG` on the catalog.
- `USE SCHEMA` on the artifact schema.
- `READ VOLUME` on the artifact volume to install wheels.
- `WRITE VOLUME` on the artifact volume if it uploads the wheels.

If the workload runs as a different user, service principal, or group, grant it
access explicitly:

```bash
export WORKLOAD_PRINCIPAL=<user-or-service-principal-or-group>

databricks grants update CREDENTIAL "$CW_SERVICE_CREDENTIAL" \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"changes\":[{\"principal\":\"${WORKLOAD_PRINCIPAL}\",\"add\":[\"ACCESS\"]}]}"

databricks grants update CATALOG "$CATALOG" \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"changes\":[{\"principal\":\"${WORKLOAD_PRINCIPAL}\",\"add\":[\"USE CATALOG\"]}]}"

databricks grants update SCHEMA "${CATALOG}.${ARTIFACT_SCHEMA}" \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"changes\":[{\"principal\":\"${WORKLOAD_PRINCIPAL}\",\"add\":[\"USE SCHEMA\"]}]}"

databricks grants update VOLUME "${CATALOG}.${ARTIFACT_SCHEMA}.${ARTIFACT_VOLUME}" \
  --profile "$DATABRICKS_PROFILE" \
  --json "{\"changes\":[{\"principal\":\"${WORKLOAD_PRINCIPAL}\",\"add\":[\"READ VOLUME\"]}]}"
```

## 4. Build the Instrumentation Wheels

Create a local build environment:

```bash
export BUILD_VENV=${BUILD_VENV:-.venv}
python3 -m venv "$BUILD_VENV"
. "$BUILD_VENV/bin/activate"
python -m pip install --upgrade pip build wheel hatchling setuptools
```

Build the main `pyspark-otel` wheel:

```bash
python -m build --wheel --no-isolation
export PYSPARK_OTEL_WHEEL=$(ls -t dist/pyspark_otel-*.whl | head -1)
```

Build the CloudWatch startup wheel with the non-secret destination config baked
in:

```bash
export CLOUDWATCH_STARTUP_CONFIG_JSON=$(python - <<PY
import json
import os

print(json.dumps({
    "service_credential": os.environ["CW_SERVICE_CREDENTIAL"],
    "region": os.environ["AWS_REGION"],
    "log_group": os.environ["CW_LOG_GROUP"],
    "log_stream": os.environ["CW_LOG_STREAM"],
    "service_name": "pyspark-otel-cloudwatch-e2e",
    "logger_name": "",
    "level": "INFO",
    "validation": "raise",
    "startup_timeout_seconds": 120,
}))
PY
)

(
  cd examples/databricks/cloudwatch_startup
  CLOUDWATCH_OTEL_STARTUP_CONFIG_JSON="$CLOUDWATCH_STARTUP_CONFIG_JSON" \
    python -m build --wheel --no-isolation
)

export CLOUDWATCH_STARTUP_WHEEL=$(ls -t \
  examples/databricks/cloudwatch_startup/dist/databricks_cloudwatch_otel_startup-*.whl \
  | head -1)
```

The startup wheel installs a `.pth` file, so workload code does not call
`configure_cloudwatch_log_export()` or attach logging handlers.

## 5. Upload Wheels to the UC Volume

```bash
databricks fs mkdirs "dbfs:${ARTIFACT_VOLUME_PATH}" \
  --profile "$DATABRICKS_PROFILE"

databricks fs cp "$PYSPARK_OTEL_WHEEL" \
  "dbfs:${ARTIFACT_VOLUME_PATH}/$(basename "$PYSPARK_OTEL_WHEEL")" \
  --overwrite \
  --profile "$DATABRICKS_PROFILE"

databricks fs cp "$CLOUDWATCH_STARTUP_WHEEL" \
  "dbfs:${ARTIFACT_VOLUME_PATH}/$(basename "$CLOUDWATCH_STARTUP_WHEEL")" \
  --overwrite \
  --profile "$DATABRICKS_PROFILE"
```

## 6. Create the Base Environment

For a Databricks Serverless base environment, add these dependencies:

```text
/Volumes/<catalog>/<schema>/<volume>/<pyspark_otel wheel name>
/Volumes/<catalog>/<schema>/<volume>/<databricks_cloudwatch_otel_startup wheel name>
boto3>=1.34,<2
opentelemetry-exporter-otlp-proto-http>=1.28,<2
```

In a job definition, the same environment looks like this:

```json
{
  "environment_key": "cloudwatch_base",
  "spec": {
    "client": "4",
    "dependencies": [
      "/Volumes/<catalog>/<schema>/<volume>/<pyspark_otel wheel name>",
      "/Volumes/<catalog>/<schema>/<volume>/<databricks_cloudwatch_otel_startup wheel name>",
      "boto3>=1.34,<2",
      "opentelemetry-exporter-otlp-proto-http>=1.28,<2"
    ]
  }
}
```

## 7. Submit a Smoke Job

Create a tiny notebook that only uses normal Python logging:

```bash
cat > /tmp/cloudwatch_baked_smoke.py <<'PY'
import json
import logging

import cloudwatch_otel_startup

marker = dbutils.widgets.get("marker")

cloudwatch_otel_startup.assert_configured(timeout_seconds=120)
logging.getLogger("customer.app").warning(marker)
cloudwatch_otel_startup.force_flush(timeout_millis=10000)

dbutils.notebook.exit(json.dumps({
    "marker": marker,
    "startup": cloudwatch_otel_startup.status(),
}))
PY

export DATABRICKS_USER_NAME=$(databricks current-user me \
  --profile "$DATABRICKS_PROFILE" \
  -o json \
  | python -c 'import json,sys; print(json.load(sys.stdin)["userName"])')
export WORKSPACE_DIR="/Workspace/Users/${DATABRICKS_USER_NAME}/pyspark-otel-cloudwatch-${RUN_ID}"

databricks workspace mkdirs "$WORKSPACE_DIR" \
  --profile "$DATABRICKS_PROFILE"
databricks workspace import "$WORKSPACE_DIR/cloudwatch_baked_smoke" \
  --profile "$DATABRICKS_PROFILE" \
  --file /tmp/cloudwatch_baked_smoke.py \
  --format SOURCE \
  --language PYTHON \
  --overwrite
```

Submit the one-time Serverless job:

```bash
export MARKER="cloudwatch baked startup marker ${RUN_ID}"
export SUBMIT_JSON=/tmp/cloudwatch-baked-submit-${RUN_ID}.json

python - <<PY
import json
import os
from pathlib import Path

payload = {
    "run_name": f"pyspark-otel CloudWatch startup smoke {os.environ['RUN_ID']}",
    "tasks": [
        {
            "task_key": "cloudwatch_baked_smoke",
            "notebook_task": {
                "notebook_path": f"{os.environ['WORKSPACE_DIR']}/cloudwatch_baked_smoke",
                "base_parameters": {"marker": os.environ["MARKER"]},
            },
            "environment_key": "cloudwatch_base",
        }
    ],
    "environments": [
        {
            "environment_key": "cloudwatch_base",
            "spec": {
                "client": "4",
                "dependencies": [
                    f"{os.environ['ARTIFACT_VOLUME_PATH']}/{Path(os.environ['PYSPARK_OTEL_WHEEL']).name}",
                    f"{os.environ['ARTIFACT_VOLUME_PATH']}/{Path(os.environ['CLOUDWATCH_STARTUP_WHEEL']).name}",
                    "boto3>=1.34,<2",
                    "opentelemetry-exporter-otlp-proto-http>=1.28,<2",
                ],
            },
        }
    ],
}
Path(os.environ["SUBMIT_JSON"]).write_text(json.dumps(payload), encoding="utf-8")
PY

databricks jobs submit \
  --profile "$DATABRICKS_PROFILE" \
  --json "@${SUBMIT_JSON}" \
  --timeout 20m \
  -o json
```

## 8. Verify the Marker in CloudWatch

CloudWatch Logs can lag by a few seconds. Poll for the marker:

```bash
python - <<'PY'
import json
import os
import subprocess
import sys
import time

deadline = time.time() + 180
while time.time() < deadline:
    result = subprocess.run(
        [
            "aws", "logs", "filter-log-events",
            "--profile", os.environ["AWS_PROFILE"],
            "--region", os.environ["AWS_REGION"],
            "--log-group-name", os.environ["CW_LOG_GROUP"],
            "--log-stream-names", os.environ["CW_LOG_STREAM"],
            "--output", "json",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    payload = json.loads(result.stdout)
    for event in payload.get("events", []):
        if os.environ["MARKER"] in event.get("message", ""):
            print(json.dumps(event, indent=2))
            sys.exit(0)
    time.sleep(5)

raise SystemExit("CloudWatch marker not found")
PY
```

Success means the base environment loaded both wheels, the startup `.pth`
configured CloudWatch export before workload logging, Databricks resolved the
UC service credential, AWS accepted the signed OTLP request, and the log record
landed in CloudWatch Logs.

## Troubleshooting

- `Timed out waiting for Databricks dbutils`: the startup wheel is running
  outside a Databricks notebook runtime or Serverless did not expose `dbutils`
  before the timeout.
- `CloudWatch log stream ... was not found`: the role is missing
  `logs:CreateLogStream` or `logs:DescribeLogStreams`, or the credential points
  at the wrong AWS account or region.
- `AccessDenied` from STS: the IAM role trust policy external ID, UC master role
  ARN, or Databricks credential role ARN is wrong.
- `role ... was found to be non self-assuming`: the IAM role is missing either
  self-assume trust or an `sts:AssumeRole` permission on itself. Check both the
  CloudWatch service role and the UC storage role.
- `AccessDenied` from CloudWatch Logs: the service role policy does not include
  `logs:PutOpenTelemetryLogs` for the target log group.
- Wheel install failure: verify the runner has `READ VOLUME`, `USE CATALOG`,
  and `USE SCHEMA` on the artifact volume path.
