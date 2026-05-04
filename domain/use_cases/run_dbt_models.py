from application.services.dbt_service import DbtService


class RunDbtModelsUseCase:
    """Executes dbt models for the analytics layer."""

    def __init__(self, service: DbtService) -> None:
        self._service = service

    def execute(self) -> None:
        self._service.run_models()
