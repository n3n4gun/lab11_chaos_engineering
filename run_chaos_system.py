"""Точка входа: LocalStack должен быть запущен отдельно через Docker Compose."""
from resilience_monitor import ResilienceMonitor
from resilient_pipeline import ResilientDataPipeline


def run_chaos_engineering_system():
    pipeline = ResilientDataPipeline()
    pipeline.setup_infrastructure()
    print('Базовый запуск:', pipeline.run_resilient_pipeline())
    monitor = ResilienceMonitor(pipeline=pipeline)
    monitor.collect_metrics(duration=60, interval=10)
    print('Отчёт устойчивости:', monitor.generate_resilience_report())
    print('Отчёт экспериментов:', pipeline.chaos.generate_report())


if __name__ == '__main__':
    run_chaos_engineering_system()
