# Simple Dockerfile for CrawlerAI - KISS principle
FROM python:3.11-slim

# Set environment variables
ENV PYTHONUNBUFFERED=1

# Install system dependencies
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy everything first
COPY . .

# Install Python dependencies - simple and compatible
RUN pip install --no-cache-dir \
    fastapi \
    uvicorn[standard] \
    celery[redis] \
    aiohttp \
    requests \
    beautifulsoup4 \
    click \
    rich

# Default command (can be overridden)
CMD ["uvicorn", "crawlerai.main:app", "--host", "0.0.0.0", "--port", "8000"]