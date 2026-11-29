FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
COPY wheels ./wheels
# Install the Kafka library from the copy kept in this repo (no internet needed
# at build time); only if that fails, fall back to downloading it patiently.
RUN pip install --no-cache-dir --no-index --find-links=wheels -r requirements.txt \
 || pip install --no-cache-dir --prefer-binary --retries 10 --timeout 120 -r requirements.txt
COPY . .
CMD ["python", "main.py"]
