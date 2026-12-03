FROM python:3.12-slim
RUN pip install --no-cache-dir nats-py==2.10.0 boto3==1.40.0 pyarrow==21.0.0
WORKDIR /work
ENTRYPOINT ["python", "/work/tools/demo.py"]
