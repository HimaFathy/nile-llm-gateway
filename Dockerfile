#   docker build -t nile-llm-gateway .
#   docker run --rm -p 8080:8080 -e GATEWAY_UPSTREAM_URL=https://your-provider/v1/chat/completions nile-llm-gateway
# Without a real provider, docker-compose.yml runs the gateway against the local
# fake provider so every measurement in the README can be reproduced offline.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY scripts ./scripts
COPY tests ./tests
COPY Makefile ./

RUN pip install --no-cache-dir -e ".[dev]"

EXPOSE 8080
CMD ["uvicorn", "nile_gateway.app:app_factory", "--factory", "--host", "0.0.0.0", "--port", "8080"]
