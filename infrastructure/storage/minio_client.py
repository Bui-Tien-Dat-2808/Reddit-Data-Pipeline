from pathlib import Path

import boto3

from shared.config.settings import MinioSettings


class MinioStorageClient:
    """S3-compatible client for MinIO operations."""

    def __init__(self, settings: MinioSettings) -> None:
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.endpoint_url,
            aws_access_key_id=settings.access_key,
            aws_secret_access_key=settings.secret_key,
            region_name=settings.region,
        )

    def upload_file(
        self,
        bucket_name: str,
        object_name: str,
        file_path: Path,
        content_type: str,
    ) -> None:
        self._client.upload_file(
            Filename=str(file_path),
            Bucket=bucket_name,
            Key=object_name,
            ExtraArgs={"ContentType": content_type},
        )
