# Image de l'application FraudGuard (API FastAPI + interface web/PWA).
# Construite depuis la racine du dépôt : docker compose --profile app build app
FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    FRONTEND_DIR=/opt/fraudguard/frontend
WORKDIR /opt/fraudguard

COPY pyproject.toml README.md ./
COPY src ./src
COPY frontend ./frontend
RUN pip install . && useradd --create-home --uid 10001 fraudguard

USER fraudguard
EXPOSE 8070
HEALTHCHECK --interval=15s --timeout=5s --retries=5 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8070/api/health')"
CMD ["python", "-m", "fraudguard.api", "--host", "0.0.0.0", "--port", "8070"]
