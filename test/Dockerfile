FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pip install --no-cache-dir flask grpcio grpcio-tools psutil

COPY . .

RUN python -m grpc_tools.protoc -I./proto --python_out=./exporter --grpc_python_out=./exporter ./proto/monitor.proto && \
    python -m grpc_tools.protoc -I./proto --python_out=./monitor --grpc_python_out=./monitor ./proto/monitor.proto

EXPOSE 9000

CMD ["python", "-u", "monitor/monitor_server.py"]
