FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.12.3 /uv /uvx /bin/

ENV PATH="/app/.venv/bin:$PATH" \
    DBT_LOG_PATH="/tmp/tickermeld-dbt/logs" \
    DBT_TARGET_PATH="/tmp/tickermeld-dbt/target" \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --only-group dbt --no-install-project

COPY dbt dbt

RUN useradd --create-home --uid 10001 dbt

USER dbt

ENTRYPOINT ["dbt"]
CMD ["--help"]
