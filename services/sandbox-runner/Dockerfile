FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY sandbox-runner/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt
COPY common/day28_common /app/day28_common
COPY sandbox-runner/app /app/app
# Chạy root vì cần docker.sock (rủi ro đã biết, ghi trong báo cáo). Người gọi KHÔNG chọn được image/mount/mạng.
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --retries=5 --start-period=10s \
  CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:8000/health',timeout=4)"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
