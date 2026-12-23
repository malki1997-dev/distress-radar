FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install --upgrade pip && pip install -r requirements.txt

COPY src ./src

RUN useradd --create-home appuser \
    && mkdir -p /app/data/bronze /app/data/silver /app/data/gold /app/storage \
    && chown -R appuser:appuser /app
USER appuser

CMD ["python", "-m", "src.main"]
