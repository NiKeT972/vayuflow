# syntax=docker/dockerfile:1
# Pipeline image: `docker compose --profile app up -d` runs the Prefect schedules
# (hourly + daily) next to the core stack. Config comes from .env at run time; nothing
# secret is baked into the image.
#
# Behind a TLS-intercepting proxy/antivirus, pass its root CA as a build secret (not a
# layer):  docker build --secret id=extra_ca,src=proxy-root.pem .
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN useradd --create-home --uid 10001 vayu
WORKDIR /app

# pip with pip's CA bundle plus the optional extra CA (only for this RUN).
COPY <<'SH' /usr/local/bin/pipx-ca
#!/bin/sh
set -e
if [ -s /run/secrets/extra_ca ]; then
  cat "$(python -c 'import pip._vendor.certifi as c; print(c.where())')" /run/secrets/extra_ca > /tmp/ca.pem
  export PIP_CERT=/tmp/ca.pem
fi
pip "$@"
rm -f /tmp/ca.pem
SH
RUN chmod +x /usr/local/bin/pipx-ca

# Dependencies first so code edits don't bust the layer cache.
COPY pyproject.toml README.md ./
RUN --mount=type=secret,id=extra_ca,required=false \
    mkdir -p src/vayuflow && touch src/vayuflow/__init__.py \
    && pipx-ca install -e ".[streaming]" && rm -rf src

COPY src ./src
COPY sql ./sql
COPY dbt ./dbt
RUN --mount=type=secret,id=extra_ca,required=false \
    pipx-ca install --no-deps -e . && mkdir -p data && chown -R vayu:vayu /app
USER vayu

ENTRYPOINT ["vayuflow"]
CMD ["serve"]
