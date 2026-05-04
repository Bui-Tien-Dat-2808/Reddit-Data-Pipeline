from application.services.warehouse_load_service import WarehouseLoadService
from infrastructure.database.postgres_client import PostgresClient
from shared.config.settings import get_settings


def main() -> None:
    settings = get_settings()
    service = WarehouseLoadService(settings, PostgresClient(settings.postgres))
    service.load_silver_to_postgres()


if __name__ == "__main__":
    main()
