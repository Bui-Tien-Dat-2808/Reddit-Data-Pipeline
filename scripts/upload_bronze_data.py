import argparse
from pathlib import Path

from application.services.bronze_storage_service import BronzeStorageService
from domain.use_cases.upload_bronze_data import UploadBronzeDataUseCase
from infrastructure.database.postgres_client import PostgresClient
from infrastructure.storage.minio_client import MinioStorageClient
from shared.config.settings import get_settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload staged Reddit JSON to MinIO")
    parser.add_argument("--file-path", required=True, help="Local JSON file path")
    args = parser.parse_args()

    settings = get_settings()
    service = BronzeStorageService(
        settings,
        MinioStorageClient(settings.minio),
        PostgresClient(settings.postgres),
    )
    UploadBronzeDataUseCase(service).execute(Path(args.file_path))


if __name__ == "__main__":
    main()
