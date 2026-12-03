FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY crawl.py .
# 클러스터가 runAsNonRoot를 요구하므로 숫자 UID로 적는다
USER 65532:65532
ENTRYPOINT ["python", "crawl.py"]
