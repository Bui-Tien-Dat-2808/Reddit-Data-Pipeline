from application.services.dbt_service import DbtService
from domain.use_cases.run_dbt_models import RunDbtModelsUseCase
from shared.config.settings import get_settings


def main() -> None:
    RunDbtModelsUseCase(DbtService(get_settings())).execute()


if __name__ == "__main__":
    main()
