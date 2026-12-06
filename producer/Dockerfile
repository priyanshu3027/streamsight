FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY telemetry_producer ./telemetry_producer

RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "-m", "telemetry_producer.main"]
