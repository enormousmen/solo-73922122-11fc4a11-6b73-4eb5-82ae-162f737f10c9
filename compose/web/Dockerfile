FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv/app

# 构建上下文是仓库根（见 docker-compose.yml 的 context: ..），
# 所以 requirements 与 app/ 都要带相对仓库根的路径。
COPY compose/web/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN mkdir -p /data/state

EXPOSE 8000
HEALTHCHECK --interval=5s --timeout=3s --retries=20 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/status', timeout=3)" || exit 1

# 显式 --workers 1：连接配额（A+B 最多 4 条）是单进程内的保证，
# 多 worker 会让每个进程各占一份配额。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
