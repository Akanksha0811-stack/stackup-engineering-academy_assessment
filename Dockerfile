# Presight ETL pipeline - multi-stage, non-root image (Task 4.1)
# Author: Akanksha Shreya
#
#   docker build -t presight-etl .
#   docker run --rm -v "$(pwd)/outputs:/app/outputs" presight-etl     # <- the task's command; no datasets mount needed
#
# The three source datasets are BAKED INTO the image (the first version needed an extra
# `-v datasets:/app/datasets`, which the task's run command does not provide). To run on
# other data, override with -v <dir>:/app/datasets and/or -e DATA_DIR / OUTPUT_DIR.

# ---- Stage 1: builder -------------------------------------------------------
# Installs the pinned dependencies into a virtualenv; compilers, pip caches and
# build tooling never reach the final image.
FROM python:3.11-slim AS builder

WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements-etl.txt .
RUN pip install --no-cache-dir -r requirements-etl.txt

# ---- Stage 2: runtime -------------------------------------------------------
FROM python:3.11-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/opt/venv/bin:$PATH" \
    DATA_DIR=/app/datasets \
    OUTPUT_DIR=/app/outputs

# Run as an unprivileged user, not root.
RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin etl
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

# The completed pipeline (Tasks 1.1 / 1.3 / 2.2) and the config-driven DQ framework it calls.
COPY solutions/submissions/Akanksha/01_foundations/etl_pipeline.py .
COPY solutions/submissions/Akanksha/04_infrastructure/dq_framework.py .
COPY solutions/submissions/Akanksha/04_infrastructure/dq_config.yaml .

# Source data (the events stream is excluded by .dockerignore - the ETL does not use it).
COPY datasets/projects.csv datasets/employees.csv datasets/transactions.json datasets/employees_salary_history.csv /app/datasets/

# Only the output folder is writable by the runtime user. The code and the datasets stay owned by
# root (read-only to the pipeline), and no chown over /app means no duplicated data layer.
RUN mkdir -p /app/outputs && chown etl:etl /app/outputs
USER etl

# Exit code 0 = success, 2 = stopped by the data-quality gate.
ENTRYPOINT ["python", "etl_pipeline.py"]
