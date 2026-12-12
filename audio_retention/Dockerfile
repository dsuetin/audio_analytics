FROM python:3.11-slim

WORKDIR /app

# Install boto3 (+ psycopg2 для read-only гейта состояния задач live_dd —
# spool sync 2026-12-11)
RUN pip install --no-cache-dir boto3 psycopg2-binary

# Copy the retention monitor script + spool sync module
COPY retention_monitor.py /app/retention_monitor.py
COPY spool_sync.py /app/spool_sync.py

# Create directories for logs, locks and reports
RUN mkdir -p /var/log/audio_retention /var/lib/audio_retention /var/retention/reports

# Set environment defaults (7-day retention; DELETE mode enabled by explicit
# operator approval on 2026-11-26 after successful dry runs of 2026-11-25/26)
ENV AUDIO_RETENTION_DAYS=7
ENV TIMEZONE=Europe/Moscow
ENV DRY_RUN=false
ENV MODE=scheduled
ENV SCHEDULE_HOUR=3
ENV MAX_PARALLEL_DELETES=10
ENV LOG_FILE=/var/log/audio_retention/retention.log
ENV LOCK_FILE=/var/lib/audio_retention/retention.lock
ENV STATE_FILE=/var/lib/audio_retention/retention_state.json
ENV REPORT_DIR=/var/retention/reports
ENV MOUNT_FOR_DISK=/mnt/data

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
  CMD python -c "import boto3; c=boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin'); c.list_buckets(); exit(0)" || exit 1

# Run the retention monitor
CMD ["python", "retention_monitor.py"]
