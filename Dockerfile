FROM python:3.12-alpine AS dependencies
WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# Existing .50 laboratory with the transparent proxy and its passive diagnostics.
FROM dependencies AS laboratory
COPY src/ /app/
CMD ["python", "-u", "/app/main.py"]

# Default export for the diskless host. No source mounts or cloud listener.
FROM dependencies AS production
COPY src/production.py src/native_client.py src/native_bridge.py src/modbus.py \
     src/eachenergy.py src/solarman.py src/poller.py src/telemetry.py \
     src/mqtt_publisher.py src/simulator_sender.py src/version.py /app/
USER 10001:10001
CMD ["python", "-u", "/app/production.py"]
