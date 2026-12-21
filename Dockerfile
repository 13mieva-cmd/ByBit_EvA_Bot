FROM python:3.12-slim
WORKDIR /app
COPY panel.py eva.py strategy.py transport.py inflow_scanner_v4_full.py ./
ENV EVA_DIR=/data/eva_week
CMD ["python","-u","inflow_scanner_v4_full.py"]
