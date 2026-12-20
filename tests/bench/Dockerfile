# The capacity benchmark's image: the service's base image and runtime dependencies, the source, the benchmark.
# Built by run_capacity.sh from the repository root, with .core (quantdesk-core at CORE_SHA) placed there by it.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC PYTHONPATH=/app/src:/app/scripts
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt
COPY .core /tmp/core
RUN pip install --no-cache-dir --no-deps /tmp/core && rm -rf /tmp/core
COPY src /app/src
COPY scripts /app/scripts
COPY tests/bench /app/tests/bench
RUN install -d -o 10021 -g 10021 /app/out
WORKDIR /app
USER 10021:10021
ENTRYPOINT ["python", "tests/bench/tape_capacity.py"]
