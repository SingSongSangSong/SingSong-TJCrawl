FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
# 보안 패치된 OS 패키지를 받고, 실행에 필요 없는 pip(안에 든 오래된 라이브러리 포함)는 지운다
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir -r requirements.txt \
 && pip uninstall -y pip
COPY crawl.py .
# 클러스터가 runAsNonRoot를 요구하므로 숫자 UID로 적는다
USER 65532:65532
ENTRYPOINT ["python", "crawl.py"]
