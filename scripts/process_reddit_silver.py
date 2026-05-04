from application.services.spark_processing_service import SparkProcessingService
from shared.config.settings import get_settings


def main() -> None:
    service = SparkProcessingService(get_settings())
    service.process_bronze_to_silver()


if __name__ == "__main__":
    main()
