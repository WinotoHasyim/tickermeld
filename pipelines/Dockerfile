FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.12.3 /uv /uvx /bin/

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY .dlt/config.toml .dlt/config.toml
COPY pipelines pipelines

RUN useradd --create-home --uid 10001 pipeline \
    && mkdir -p .dlt/state/dev/pipelines \
    && chown -R pipeline:pipeline .dlt

USER pipeline

ENTRYPOINT ["python", "-m"]
CMD ["pipelines.assets", "--help"]
