FROM python:3.12-alpine
WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements.txt
COPY src/ /app/
CMD ["python", "-u", "/app/main.py"]
