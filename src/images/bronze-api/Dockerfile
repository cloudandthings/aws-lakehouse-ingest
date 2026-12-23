# Lambda container image for bronze_api. One image serves every API source:
# each Lambda function differs only by its event/config, not by its code.
#
# Build from the repo root (the build context must contain src/):
#   uv export --no-dev --no-emit-project --extra aws --format requirements-txt -o src/images/bronze-api/requirements.lock
#   docker build -f src/images/bronze-api/Dockerfile --platform linux/arm64 -t bronze-api .
# Use linux/amd64 for x86_64 functions. The function's architecture must match.
# The base image is pinned by digest (the multi-arch index, so arm64 and amd64 both resolve). To bump it:
# docker buildx imagetools inspect public.ecr.aws/lambda/python:3.13, then replace the digest.
FROM public.ecr.aws/lambda/python:3.13@sha256:9f2940334fc41f242f1201db2f2ff0f900169ff534fc2992c7b777489ab009ce

COPY src/images/bronze-api/requirements.lock /tmp/requirements-api.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements-api.lock --target "${LAMBDA_TASK_ROOT}" \
 && rm /tmp/requirements-api.lock

# bronze.common: the code bronze_api and bronze_db share (docs/db/design.md D1)
# Only bronze/api from the bronze package: the other source type stays out of this image.
COPY src/bronze/__init__.py "${LAMBDA_TASK_ROOT}/bronze/__init__.py"
COPY src/bronze/common "${LAMBDA_TASK_ROOT}/bronze/common"
COPY src/bronze/api "${LAMBDA_TASK_ROOT}/bronze/api"

# Only /tmp is writable on Lambda. dlt would otherwise write under $HOME.
ENV DLT_DATA_DIR=/tmp/dlt \
    DLT_PROJECT_DIR=/tmp \
    RUNTIME__DLTHUB_TELEMETRY=false \
    PYTHONDONTWRITEBYTECODE=1

CMD ["bronze.api.handler.handler"]
