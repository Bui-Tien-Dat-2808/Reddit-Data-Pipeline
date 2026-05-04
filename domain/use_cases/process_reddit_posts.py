from application.services.spark_processing_service import SparkProcessingService


class ProcessRedditPostsUseCase:
    """Runs the silver-layer Spark transformation."""

    def __init__(self, service: SparkProcessingService) -> None:
        self._service = service

    def execute(self) -> str:
        return self._service.process_bronze_to_silver()
