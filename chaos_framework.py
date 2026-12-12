"""Контролируемые сбои на уровне клиента; операции выполняются внутри контекста."""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import random
import threading
import time

import pandas as pd

from cloud_client import CloudDataClient


class ChaosFramework:
    def __init__(self, use_localstack=True, client=None):
        self.client = client if client is not None else CloudDataClient(use_localstack)
        self.experiments_log = []

    @contextmanager
    def _experiment(self, kind, description, replacements):
        originals = {name: getattr(self.client, name) for name in replacements}
        start = time.monotonic()
        success = False
        try:
            for name, factory in replacements.items():
                setattr(self.client, name, factory(originals[name]))
            yield
            success = True
        finally:
            for name, original in originals.items():
                setattr(self.client, name, original)
            self.experiments_log.append(dict(timestamp=datetime.now(timezone.utc).isoformat(),
                type=kind, description=description, success=success, duration=time.monotonic()-start))

    def network_latency(self, latency_ms=200):
        if latency_ms < 0:
            raise ValueError('latency_ms должен быть неотрицательным')
        def wrap(original):
            def delayed(*args, **kwargs):
                time.sleep(latency_ms / 1000)
                return original(*args, **kwargs)
            return delayed
        return self._experiment('NETWORK_LATENCY', f'{latency_ms} мс', {'upload_csv_to_s3': wrap})

    def service_failure(self, service_type):
        methods = {'S3': ('upload_csv_to_s3', 'download_csv_from_s3'),
                   'SQS': ('send_message', 'receive_messages')}
        if service_type not in methods:
            raise ValueError('Поддерживаются только S3 и SQS')
        def wrap(original):
            def fail(*args, **kwargs):
                raise ConnectionError(f'{service_type} недоступен: эксперимент')
            return fail
        return self._experiment('SERVICE_FAILURE', service_type, {name: wrap for name in methods[service_type]})

    def data_corruption(self, probability=0.3):
        if not 0 <= probability <= 1:
            raise ValueError('probability должна быть между 0 и 1')
        def wrap(original):
            def corrupt(dataframe, bucket_name, file_key):
                data = dataframe.copy()
                if random.random() < probability and not data.empty:
                    kind = random.choice(('null', 'duplicate', 'format', 'truncate'))
                    if kind == 'null':
                        data.loc[data.index[0], 'amount'] = None
                    elif kind == 'duplicate':
                        data = pd.concat([data, data.iloc[[0]]], ignore_index=True)
                    elif kind == 'format':
                        data.loc[data.index[0], 'amount'] = 'INVALID'
                    else:
                        data = data.iloc[:len(data)//2]
                return original(data, bucket_name, file_key)
            return corrupt
        return self._experiment('DATA_CORRUPTION', f'Вероятность {probability}', {'upload_csv_to_s3': wrap})

    def high_cpu_load(self, duration=5, load_percent=50):
        if duration < 0 or not 1 <= load_percent <= 100:
            raise ValueError('Некорректная длительность или процент нагрузки')
        start = time.monotonic()
        def work():
            while time.monotonic() - start < duration:
                end = time.monotonic() + 0.1 * load_percent / 100
                while time.monotonic() < end:
                    pass
                time.sleep(0.1 * (100-load_percent)/100)
        worker = threading.Thread(target=work)
        worker.start()
        worker.join()
        self.experiments_log.append(dict(timestamp=datetime.now(timezone.utc).isoformat(), type='HIGH_CPU_LOAD',
            description=f'{load_percent}% одного потока', success=True, duration=time.monotonic()-start))

    def memory_pressure(self, duration=5, memory_mb=50):
        if duration < 0 or not 0 <= memory_mb <= 256:
            raise ValueError('Допустимо от 0 до 256 MiB и неотрицательная длительность')
        start = time.monotonic()
        blocks = [bytearray(1024 * 1024) for _ in range(memory_mb)]
        try:
            time.sleep(duration)
        finally:
            blocks.clear()
        self.experiments_log.append(dict(timestamp=datetime.now(timezone.utc).isoformat(), type='MEMORY_PRESSURE',
            description=f'{memory_mb} MiB', success=True, duration=time.monotonic()-start))

    def run_chaos_monkey(self, operation, duration=30, interval=2):
        if duration <= 0 or interval <= 0:
            raise ValueError('duration и interval должны быть положительными')
        deadline = time.monotonic() + duration
        count = 0
        while time.monotonic() < deadline:
            experiment = random.choice([self.network_latency(), self.service_failure('S3'),
                                        self.service_failure('SQS'), self.data_corruption()])
            with experiment:
                try:
                    operation()
                except Exception as exc:
                    print(f'Операция завершилась ошибкой во время эксперимента: {exc}')
            count += 1
            time.sleep(min(interval, max(0, deadline-time.monotonic())))
        return count

    def generate_report(self, path='chaos_report.json'):
        if not self.experiments_log:
            return None
        total = len(self.experiments_log)
        successful = sum(item['success'] for item in self.experiments_log)
        report = dict(timestamp=datetime.now(timezone.utc).isoformat(), total_experiments=total,
                      successful_experiments=successful, success_rate=100*successful/total,
                      experiment_details=self.experiments_log)
        with open(path, 'w', encoding='utf-8') as file:
            json.dump(report, file, ensure_ascii=False, indent=2)
        return report
