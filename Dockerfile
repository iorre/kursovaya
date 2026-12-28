FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY run_demo.py .
COPY web_app.py .
COPY metrics_exporter.py .
COPY event.schema.json .
COPY web ./web
CMD ["python", "run_demo.py"]
