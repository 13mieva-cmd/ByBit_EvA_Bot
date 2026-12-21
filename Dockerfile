FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir websockets==16.0
COPY phase.py micro.py panel.py eva.py strategy.py transport.py inflow_scanner_v4_full.py ./
ENV EVA_DIR=/data/eva_week
CMD ["python","-u","inflow_scanner_v4_full.py"]
