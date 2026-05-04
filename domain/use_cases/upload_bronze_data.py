from pathlib import Path

from application.services.bronze_storage_service import BronzeStorageService


class UploadBronzeDataUseCase:
    """Uploads raw Reddit data to the bronze layer."""

    def __init__(self, service: BronzeStorageService) -> None:
        self._service = service

    def execute(self, file_path: Path) -> str:
        return self._service.upload_raw_file(file_path)
