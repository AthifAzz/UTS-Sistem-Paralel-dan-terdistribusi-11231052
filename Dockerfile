FROM python:3.11-slim

# Metadata
LABEL maintainer="UTS Sistem Terdistribusi"
LABEL description="Pub-Sub Log Aggregator dengan Idempotent Consumer"

# Buat non-root user untuk keamanan
RUN adduser --disabled-password --gecos '' appuser \
    && mkdir -p /app/data \
    && chown -R appuser:appuser /app

WORKDIR /app

# Install dependencies terlebih dahulu (layer caching)
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/ ./src/

# Volume untuk persistensi dedup store
VOLUME ["/app/data"]

# Ubah ke non-root user
USER appuser

# Expose port
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')" || exit 1

# Jalankan aplikasi
CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8080"]
