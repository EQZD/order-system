FROM python:3.12-slim
WORKDIR /app
ARG SERVICE
COPY shared/ ./shared/
COPY ${SERVICE}/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ${SERVICE}/ .
ENV PYTHONPATH=/app
CMD ["python", "-u", "main.py"]