import subprocess

from shared.config.settings import Settings
from shared.logging.logger import get_logger


class DbtService:
    """Executes dbt models for the business layer."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._logger = get_logger(__name__)

    def run_models(self) -> None:
        command = [
            "dbt",
            "run",
            "--project-dir",
            str(self._settings.dbt.project_dir),
            "--profiles-dir",
            str(self._settings.dbt.project_dir),
        ]
        self._logger.info("Running dbt models")
        subprocess.run(command, check=True)
