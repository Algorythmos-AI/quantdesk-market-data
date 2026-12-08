# syntax=docker/dockerfile:1
# quantdesk-market-data image. Multi-stage: wheels are built in `build`; the final stage has no compiler, no git, no pip,
# no tests and runs as a non-root user. quantdesk-core comes from `.core/`, a checkout of the repository at CORE_SHA
# placed there by CI (a git dependency cannot carry a hash).
#
#   container command           python -m quantdesk_market_data serve      (the compose service)
#   scheduled jobs              docker compose run --rm job probe | archive   (arguments after the service)
#   by hand                     docker compose run --rm job p2-report --day ... | prune [--delete]

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS build
WORKDIR /src
COPY requirements-build.txt ./
RUN pip install --no-cache-dir --require-hashes -r requirements-build.txt
COPY .core ./.core
RUN pip wheel --no-cache-dir --no-deps --no-build-isolation -w /wheels ./.core
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY contracts ./contracts
RUN pip wheel --no-cache-dir --no-deps --no-build-isolation -w /wheels .

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
# Security updates for the final image (Trivy gate: libzstd1 CVE-2026-124851).
RUN apt-get update && apt-get -y --no-install-recommends upgrade && rm -rf /var/lib/apt/lists/*
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC
COPY requirements.txt /tmp/requirements.txt
COPY --from=build /wheels /tmp/wheels
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt \
 && pip install --no-cache-dir --no-deps /tmp/wheels/*.whl \
 && rm -rf /tmp/wheels /tmp/requirements.txt \
 && pip uninstall -y pip \
 && useradd --system --uid 10021 --no-create-home --shell /usr/sbin/nologin qd
USER 10021:10021
EXPOSE 8081
HEALTHCHECK --interval=30s --timeout=6s --start-period=60s --retries=3 CMD ["python", "-I", "-m", "quantdesk_market_data", "healthcheck"]
ENTRYPOINT ["python", "-I", "-m", "quantdesk_market_data"]
CMD ["serve"]
