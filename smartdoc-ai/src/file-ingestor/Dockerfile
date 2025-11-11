# SmartDoc-AI/src/file-ingestor/Dockerfile

FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    libmagic1 \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

# Copy requirements first
COPY src/file-ingestor/requirements.txt .

# Install Python dependencies  
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY src/file-ingestor/ .
COPY src/shared_lib/ ./shared_lib/
COPY src/config/ ./config/

# Create directories
RUN mkdir -p /data/smartdoc/input \
    /data/smartdoc/processed \
    /data/smartdoc/rejected \
    /data/smartdoc/temp

# Non-root user
RUN useradd -m -u 1001 appuser \
    && chown -R appuser:appuser /app /data

USER appuser

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import requests; requests.get('http://localhost:8000/health')"

EXPOSE 8000

CMD ["python", "main.py"]