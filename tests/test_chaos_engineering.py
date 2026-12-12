import json

import pandas as pd
import pytest

from chaos_framework import ChaosFramework
from resilient_pipeline import ResilientDataPipeline
from resilience_monitor import ResilienceMonitor


class FakeClient:
    def __init__(self):
        self.objects = {}
        self.messages = []
        self.failures = 0

    def create_bucket(self, name):
        pass

    def create_queue(self, name):
        return name

    def upload_csv_to_s3(self, data, bucket_name, file_key):
        if self.failures:
            self.failures -= 1
            raise ConnectionError('временный отказ')
        self.objects[bucket_name, file_key] = data.copy()
        return True

    def download_csv_from_s3(self, bucket_name, file_key):
        return self.objects[bucket_name, file_key].copy()

    def send_message(self, queue_url, message):
        self.messages.append(message)
        return True

    def receive_messages(self, queue_url, max_messages=10):
        return self.messages[:max_messages]

    def queue_size(self, queue_url):
        return len(self.messages)


@pytest.fixture
def pipeline():
    instance = ResilientDataPipeline(client=FakeClient(), sleep=lambda _: None)
    instance.setup_infrastructure()
    return instance


def test_latency_applies_to_upload_and_is_restored(pipeline, monkeypatch):
    delays = []
    monkeypatch.setattr('chaos_framework.time.sleep', delays.append)
    data = pipeline.generate_sample_data(3)
    with pipeline.chaos.network_latency(200):
        pipeline.client.upload_csv_to_s3(data, 'bucket', 'key')
    pipeline.client.upload_csv_to_s3(data, 'bucket', 'other')
    assert delays == [0.2]


def test_service_failure_restores_even_on_exception(pipeline):
    data = pipeline.generate_sample_data(3)
    with pytest.raises(ConnectionError):
        with pipeline.chaos.service_failure('S3'):
            pipeline.client.upload_csv_to_s3(data, 'bucket', 'key')
    assert pipeline.client.upload_csv_to_s3(data, 'bucket', 'key')


def test_corruption_detected(pipeline, monkeypatch):
    monkeypatch.setattr('chaos_framework.random.choice', lambda _: 'duplicate')
    data = pipeline.generate_sample_data(4)
    with pipeline.chaos.data_corruption(1):
        pipeline.client.upload_csv_to_s3(data, pipeline.raw_bucket, 'raw/data.csv')
    with pytest.raises(ValueError):
        pipeline.process_data('data.csv', expected_count=4)


def test_retry_and_dlq(pipeline):
    pipeline.client.failures = 2
    assert pipeline.upload_with_retry(pd.DataFrame({'a': [1]}), 'b', 'k', 3)
    assert pipeline.retry_count == 2
    pipeline.client.failures = 3
    assert not pipeline.upload_with_retry(pd.DataFrame({'a': [1]}), 'b', 'k', 3)
    assert pipeline.client.messages[0]['attempts'] == 3


def test_circuit_breaker_opens_and_recovers(pipeline):
    def fail():
        raise ValueError('ошибка')
    for _ in range(3):
        with pytest.raises(ValueError):
            pipeline.process_with_circuit_breaker(fail)
    assert pipeline.process_with_circuit_breaker(lambda: True) is None
    pipeline.circuit_breaker_opened -= pipeline.reset_timeout + 1
    assert pipeline.process_with_circuit_breaker(lambda: True) is True


def test_pipeline_and_reports(pipeline, tmp_path):
    assert pipeline.run_resilient_pipeline()
    with pipeline.chaos.network_latency(0):
        assert pipeline.run_resilient_pipeline()
    chaos_path = tmp_path / 'chaos.json'
    assert pipeline.chaos.generate_report(chaos_path)['total_experiments'] == 1
    assert json.loads(chaos_path.read_text(encoding='utf-8'))['total_experiments'] == 1
    monitor = ResilienceMonitor(pipeline=pipeline)
    monitor.metrics.append(dict(timestamp='test', iteration=1, pipeline_success=True, pipeline_duration=0.1,
                                retry_count=0, dlq_errors=0, chaos_experiments=1))
    report = monitor.generate_resilience_report(tmp_path / 'resilience.json', tmp_path / 'metrics.png')
    assert report['success_rate'] == 100
    assert (tmp_path / 'metrics.png').exists()


def test_monkey_runs_operation(pipeline):
    calls = []
    assert pipeline.chaos.run_chaos_monkey(lambda: calls.append(1), duration=0.01, interval=0.02) == 1
    assert calls == [1]
