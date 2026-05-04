from application.services.warehouse_load_service import WarehouseLoadService


class LoadRedditPostsUseCase:
    """Loads silver data into PostgreSQL."""

    def __init__(self, service: WarehouseLoadService) -> None:
        self._service = service

    def execute(self) -> None:
        self._service.load_silver_to_postgres()
