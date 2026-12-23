# Lambda container image for bronze_db (docs/db/design.md Packaging). One x86_64 image carries
# every driver (D9); each Lambda function differs only by its event/config, and least
# privilege is enforced per function through IAM, not by the image.
#
# Build from the repo root (the build context must contain src/):
#   mise run docker:build --db        (exports src/images/bronze-db/requirements.lock, then builds)
# linux/amd64 only: ibm_db has no aarch64 wheel. The function's architecture must be x86_64.
#
# Point the downloads at internal mirrors without editing this file (spike S8):
#   docker build -f src/images/bronze-db/Dockerfile --platform linux/amd64 \
#     --build-arg MSSQL_REPO_URL=... --build-arg ORACLE_IC_URL=... --build-arg ORACLE_IC_SHA256=... .
# The base image is pinned by digest (the multi-arch index, so arm64 and amd64 both resolve). To bump it:
# docker buildx imagetools inspect public.ecr.aws/lambda/python:3.13, then replace the digest.
FROM public.ecr.aws/lambda/python:3.13@sha256:9f2940334fc41f242f1201db2f2ff0f900169ff534fc2992c7b777489ab009ce

# Microsoft's RHEL 9 repo definition: msodbcsql18 (with unixODBC) for pyodbc
ARG MSSQL_REPO_URL=https://packages.microsoft.com/config/rhel/9/prod.repo
# Oracle Instant Client Basic (not Basic Lite: fewer character sets). Used by oracledb in
# thick mode (D10) and by ConnectorX, which loads libclntsh at runtime.
ARG ORACLE_IC_URL=https://download.oracle.com/otn_software/linux/instantclient/2326400/instantclient-basic-linux.x64-23.26.4.0.0.zip
ARG ORACLE_IC_SHA256=cab59aa3b411b3b50898e456fa9aabfe48d67e25cbc1bb23303800390ce7de26

# OS packages. libaio is Instant Client's one system dependency on AL2023 (spike S6);
# pam provides libpam.so.0, which ibm_db's bundled clidriver links against.
RUN curl -fsSL "${MSSQL_REPO_URL}" -o /etc/yum.repos.d/mssql-release.repo \
 && ACCEPT_EULA=Y dnf install -y unixODBC msodbcsql18 libaio pam unzip \
 && dnf clean all \
 && rm -rf /var/cache/dnf /var/cache/yum

# Instant Client under /opt/oracle/instantclient, checked against the pinned digest.
# Registered with the dynamic linker as well as on LD_LIBRARY_PATH, so libclntsh is found
# even if the Lambda service sets its own LD_LIBRARY_PATH.
RUN curl -fsSL "${ORACLE_IC_URL}" -o /tmp/instantclient.zip \
 && echo "${ORACLE_IC_SHA256}  /tmp/instantclient.zip" | sha256sum -c - \
 && mkdir -p /opt/oracle \
 && unzip -q /tmp/instantclient.zip -d /opt/oracle \
 && mv /opt/oracle/instantclient_* /opt/oracle/instantclient \
 && rm -rf /tmp/instantclient.zip /opt/oracle/META-INF \
 && echo /opt/oracle/instantclient > /etc/ld.so.conf.d/oracle-instantclient.conf \
 && /sbin/ldconfig
ENV LD_LIBRARY_PATH=/opt/oracle/instantclient:${LD_LIBRARY_PATH} \
    ORACLE_CLIENT_LIB_DIR=/opt/oracle/instantclient

# Kerberos (docs/db/kerberos.md): not implemented in v1. A project that
# needs it uncomments this block; only /tmp is writable on Lambda, hence the paths.
# RUN dnf install -y krb5-libs krb5-workstation && dnf clean all
# ENV KRB5_CONFIG=/tmp/krb5.conf \
#     KRB5CCNAME=FILE:/tmp/krb5cc

# Wheels only: an sdist build here would mean a dependency changed platform support.
COPY src/images/bronze-db/requirements.lock /tmp/requirements-db.lock
RUN pip install --no-cache-dir --require-hashes --only-binary :all: -r /tmp/requirements-db.lock \
      --target "${LAMBDA_TASK_ROOT}" \
 && rm /tmp/requirements-db.lock

# bronze.common: the code bronze_api and bronze_db share (docs/db/design.md D1)
# Only bronze/db from the bronze package: the other source type stays out of this image.
COPY src/bronze/__init__.py "${LAMBDA_TASK_ROOT}/bronze/__init__.py"
COPY src/bronze/common "${LAMBDA_TASK_ROOT}/bronze/common"
COPY src/bronze/db "${LAMBDA_TASK_ROOT}/bronze/db"

# Only /tmp is writable on Lambda. dlt would otherwise write under $HOME.
ENV DLT_DATA_DIR=/tmp/dlt \
    DLT_PROJECT_DIR=/tmp \
    RUNTIME__DLTHUB_TELEMETRY=false \
    PYTHONDONTWRITEBYTECODE=1

CMD ["bronze.db.handler.handler"]
