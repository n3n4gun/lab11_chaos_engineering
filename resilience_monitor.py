from datetime import datetime, timezone
import json
import time

import matplotlib.pyplot as plt
import pandas as pd

from resilient_pipeline import ResilientDataPipeline


class ResilienceMonitor:
    def __init__(self, use_localstack=True, pipeline=None):
        self.pipeline = pipeline if pipeline is not None else ResilientDataPipeline(use_localstack)
        self.chaos = self.pipeline.chaos
        self.metrics = []

    def collect_metrics(self, duration=60, interval=10):
        if duration <= 0 or interval <= 0:
            raise ValueError('duration и interval должны быть положительными')
        deadline = time.monotonic() + duration
        while time.monotonic() < deadline:
            start = time.monotonic()
            retries = self.pipeline.retry_count
            success = self.pipeline.run_resilient_pipeline(enable_chaos=True)
            self.metrics.append(dict(timestamp=datetime.now(timezone.utc).isoformat(), iteration=len(self.metrics)+1,
                pipeline_success=success, pipeline_duration=time.monotonic()-start,
                retry_count=self.pipeline.retry_count-retries, dlq_errors=self.pipeline.monitor_dead_letter_queue(),
                chaos_experiments=len(self.chaos.experiments_log)))
            time.sleep(min(interval, max(0, deadline-time.monotonic())))
        return self.metrics

    def generate_resilience_report(self, path='resilience_report.json', image_path='resilience_metrics.png'):
        if not self.metrics:
            return None
        df = pd.DataFrame(self.metrics)
        report = dict(timestamp=datetime.now(timezone.utc).isoformat(), success_rate=float(df.pipeline_success.mean()*100),
            avg_duration=float(df.pipeline_duration.mean()), total_retries=int(df.retry_count.sum()),
            dlq_messages_last=int(df.dlq_errors.iloc[-1]), total_chaos_experiments=len(self.chaos.experiments_log),
            detailed_metrics=self.metrics)
        fig, axes = plt.subplots(2, 2, figsize=(12, 8))
        axes[0, 0].plot(df.iteration, df.pipeline_success.cumsum()/df.iteration, marker='o')
        axes[0, 0].set_title('Доля успешных запусков')
        axes[0, 1].plot(df.iteration, df.pipeline_duration, marker='o')
        axes[0, 1].set_title('Длительность, с')
        axes[1, 0].bar(df.iteration, df.retry_count)
        axes[1, 0].set_title('Повторные попытки')
        axes[1, 1].bar(df.iteration, df.dlq_errors)
        axes[1, 1].set_title('Сообщения в DLQ (оценка)')
        for ax in axes.flat:
            ax.set_xlabel('Итерация')
            ax.grid(True, alpha=0.3)
        fig.tight_layout()
        fig.savefig(image_path, dpi=200)
        plt.close(fig)
        with open(path, 'w', encoding='utf-8') as file:
            json.dump(report, file, ensure_ascii=False, indent=2)
        return report
