FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

# pylsqpack 是带 C 扩展的 wheel；slim 基础镜像可直接拉取 manylinux wheel，
# 无需本地编译工具链。
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# 用 flask 内置服务器承载单机演示；生产部署可换 gunicorn。
CMD ["python", "-m", "flask", "--app", "app.server", "run", "--host", "0.0.0.0", "--port", "8000"]
