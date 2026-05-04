import json
from datetime import datetime, timezone
from pathlib import Path

from infrastructure.database.postgres_client import PostgresClient
from infrastructure.storage.minio_client import MinioStorageClient
from shared.config.settings import Settings
from shared.logging.logger import get_logger
from shared.utils.pathing import build_bronze_object_name


class BronzeStorageService:
    """Moves staged raw JSON files to the bronze layer in MinIO."""

    def __init__(
        self,
        settings: Settings,
        storage_client: MinioStorageClient,
        postgres_client: PostgresClient,
    ) -> None:
        self._settings = settings
        self._storage_client = storage_client
        self._postgres_client = postgres_client
        self._logger = get_logger(__name__)

    def upload_raw_file(self, file_path: Path) -> str:
        object_name = build_bronze_object_name(
            file_path=file_path,
            bronze_prefix=self._settings.minio.bronze_prefix,
        )
        self._logger.info("Uploading raw Reddit data to MinIO: %s", object_name)
        self._storage_client.upload_file(
            bucket_name=self._settings.minio.bucket_name,
            object_name=object_name,
            file_path=file_path,
            content_type="application/json",
        )
        self._update_watermark(file_path)
        return object_name

    def _update_watermark(self, file_path: Path) -> None:
        payload = json.loads(file_path.read_text(encoding="utf-8"))
        if not payload:
            return

        max_created_utc = max(item["created_utc"] for item in payload)
        watermark = datetime.fromtimestamp(max_created_utc, tz=timezone.utc)
        self._postgres_client.upsert_pipeline_watermark(
            pipeline_name=self._settings.pipeline_name,
            watermark=watermark,
        )
