FROM python:3.12-slim

# 两个服务共用同一镜像：web 跑 Flask，workers 跑样例进程看护脚本
WORKDIR /opt/app
COPY web/requirements.txt /opt/app/requirements.txt
RUN pip install --no-cache-dir -r /opt/app/requirements.txt
COPY web /opt/app/web
COPY workers /opt/workers
RUN chmod +x /opt/workers/entrypoint.sh

ENV PYTHONUNBUFFERED=1 \
    FORENSICS_DATA_DIR=/data
RUN mkdir -p /data
EXPOSE 8000
