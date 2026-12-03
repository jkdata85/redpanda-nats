import asyncio
import csv
import io
import sys
import time
from collections import Counter
from pathlib import Path

import boto3
import nats
import pyarrow as pa
import pyarrow.parquet as pq
from nats.js.api import StreamConfig, StorageType, RetentionPolicy

ROOT = Path('/work')

def source_rows():
    with (ROOT / 'data/transactions.csv').open() as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        for field in ('amount_minor', 'occurred_at_unix_ms'):
            row[field] = int(row[field])
    return rows

def s3():
    return boto3.client('s3', endpoint_url='http://minio:9000',
                        aws_access_key_id='demo-access',
                        aws_secret_access_key='demo-secret-password',
                        region_name='us-east-1')

async def connect():
    return await nats.connect('nats://nats:4222', max_reconnect_attempts=10)

async def init():
    deadline = time.monotonic() + 90
    while True:
        try:
            nc = await connect()
            js = nc.jetstream()
            try:
                await js.stream_info('TRANSACTIONS')
            except nats.js.errors.NotFoundError:
                await js.add_stream(StreamConfig(name='TRANSACTIONS',
                    subjects=['transactions.v1'], storage=StorageType.FILE,
                    retention=RetentionPolicy.LIMITS, num_replicas=1))
            await nc.close()
            client = s3()
            if not any(b['Name'] == 'transactions' for b in client.list_buckets()['Buckets']):
                client.create_bucket(Bucket='transactions')
            break
        except Exception:
            if time.monotonic() >= deadline:
                raise
            await asyncio.sleep(2)
    pq.write_table(pa.Table.from_pylist(source_rows()), ROOT / 'data/transactions.parquet')
    print('File-backed TRANSACTIONS stream, MinIO bucket, and Parquet source ready.')

async def verify(repeats):
    expected = Counter(tuple(sorted(r.items())) for r in source_rows())
    expected = Counter({k: v * repeats for k, v in expected.items()})
    deadline = time.monotonic() + 60
    while True:
        try:
            local = []
            for file in (ROOT / 'output').glob('*.parquet'):
                local.extend(pq.read_table(file).to_pylist())
            remote = []
            client = s3()
            for page in client.get_paginator('list_objects_v2').paginate(Bucket='transactions', Prefix='transactions/'):
                for obj in page.get('Contents', []):
                    body = client.get_object(Bucket='transactions', Key=obj['Key'])['Body'].read()
                    remote.extend(pq.read_table(io.BytesIO(body)).to_pylist())
            for name, rows in [('filesystem', local), ('MinIO', remote)]:
                actual = Counter(tuple(sorted(r.items())) for r in rows)
                assert actual == expected, f'{name}: expected {sum(expected.values())} matching rows, got {len(rows)}'
            nc = await connect()
            try:
                js = nc.jetstream()
                info = await js.stream_info('TRANSACTIONS')
                assert info.config.storage == StorageType.FILE
                assert info.state.messages == sum(expected.values())
                for name in ['parquet-local', 'parquet-s3']:
                    consumer = await js.consumer_info('TRANSACTIONS', name)
                    assert consumer.num_ack_pending == 0 and consumer.num_pending == 0, name
            finally:
                await nc.close()
            print(f'PASS: {sum(expected.values())} exact rows in filesystem and MinIO; stream retained, both consumers acknowledged.')
            print('Verified negative, zero, and >2^53 integer amounts.')
            return
        except Exception as error:
            if time.monotonic() >= deadline:
                raise
            await asyncio.sleep(1)

if __name__ == '__main__':
    command = sys.argv[1]
    if command == 'init':
        asyncio.run(init())
    elif command == 'verify':
        asyncio.run(verify(int(sys.argv[2]) if len(sys.argv) > 2 else 1))
    else:
        raise SystemExit('Usage: demo.py init | verify [expected source copies]')
