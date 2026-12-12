"""Пайплайн с повторными попытками, проверкой данных, DLQ и circuit breaker."""
from datetime import datetime, timezone
import random
import time
import uuid

import pandas as pd

from cloud_client import CloudDataClient
from chaos_framework import ChaosFramework


class ResilientDataPipeline:
    def __init__(self, use_localstack=True, client=None, sleep=time.sleep):
        self.client = client if client is not None else CloudDataClient(use_localstack)
        self.chaos = ChaosFramework(client=self.client)
        self.sleep = sleep
        self.raw_bucket = 'resilient-raw-data'
        self.processed_bucket = 'resilient-processed-data'
        self.dead_letter_queue = None
        self.retry_count = 0
        self.circuit_breaker_failures = 0
        self.circuit_breaker_opened = None
        self.reset_timeout = 30

    def setup_infrastructure(self):
        self.client.create_bucket(self.raw_bucket)
        self.client.create_bucket(self.processed_bucket)
        self.dead_letter_queue = self.client.create_queue('dead-letter-queue')

    def generate_sample_data(self, num_records=20):
        return pd.DataFrame([dict(transaction_id=f'TXN_{i:06}', customer_id=f'CUST_{random.randint(1000,9999)}',
            amount=round(random.uniform(10,1000), 2), department=random.choice(['IT','HR','Finance','Marketing']),
            timestamp=datetime.now(timezone.utc).isoformat(), status=random.choice(['PENDING','COMPLETED','FAILED']))
            for i in range(num_records)])

    def upload_with_retry(self, dataframe, bucket_name, file_key, max_retries=3):
        if max_retries < 1:
            raise ValueError('Нужна хотя бы одна попытка')
        error = None
        for attempt in range(max_retries):
            try:
                if self.client.upload_csv_to_s3(dataframe, bucket_name, file_key):
                    return True
                error = 'Клиент вернул False'
            except Exception as exc:
                error = str(exc)
            if attempt < max_retries - 1:
                self.retry_count += 1
                self.sleep(2 ** attempt)
        if self.dead_letter_queue is None:
            raise RuntimeError('DLQ не настроена')
        self.client.send_message(self.dead_letter_queue, dict(error_type='UPLOAD_FAILED', bucket=bucket_name,
            file_key=file_key, attempts=max_retries, error=error, timestamp=datetime.now(timezone.utc).isoformat()))
        return False

    def process_with_circuit_breaker(self, operation_func, *args, **kwargs):
        if self.circuit_breaker_opened is not None:
            if time.monotonic() - self.circuit_breaker_opened < self.reset_timeout:
                return None
            self.circuit_breaker_opened = None
        try:
            result = operation_func(*args, **kwargs)
            if result is None or result is False:
                raise ValueError('Операция обработки не выполнена')
        except Exception:
            self.circuit_breaker_failures += 1
            if self.circuit_breaker_failures >= 3:
                self.circuit_breaker_opened = time.monotonic()
            raise
        self.circuit_breaker_failures = 0
        return result

    def process_data(self, filename, expected_count=None):
        data = self.client.download_csv_from_s3(self.raw_bucket, f'raw/{filename}')
        required = {'transaction_id', 'customer_id', 'amount', 'department', 'timestamp', 'status'}
        if not required.issubset(data.columns) or data[list(required)].isna().any().any():
            raise ValueError('Отсутствуют обязательные поля или значения')
        if data['transaction_id'].duplicated().any() or (expected_count is not None and len(data) != expected_count):
            raise ValueError('Обнаружены дубликаты или неполный набор данных')
        data['amount'] = pd.to_numeric(data['amount'], errors='raise')
        if (data['amount'] < 0).any():
            raise ValueError('Отрицательная сумма')
        if not self.upload_with_retry(data, self.processed_bucket, f'processed/{filename}'):
            raise RuntimeError('Не удалось сохранить обработанные данные')
        return data

    def run_resilient_pipeline(self, enable_chaos=False):
        data = self.generate_sample_data(15)
        filename = f'transactions_{uuid.uuid4().hex}.csv'
        try:
            if enable_chaos:
                with self.chaos.data_corruption(0.3):
                    uploaded = self.upload_with_retry(data, self.raw_bucket, f'raw/{filename}')
            else:
                uploaded = self.upload_with_retry(data, self.raw_bucket, f'raw/{filename}')
            if not uploaded:
                return False
            return self.process_with_circuit_breaker(self.process_data, filename, len(data)) is not None
        except Exception as exc:
            print(f'Ошибка пайплайна: {exc}')
            return False

    def monitor_dead_letter_queue(self):
        return self.client.queue_size(self.dead_letter_queue)
