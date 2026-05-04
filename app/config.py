from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql://erp:erp@postgres:5432/erp"
    redis_url: str = "redis://redis:6379/0"
    stage_failure_rate: float = 0.15
    max_retries: int = 3
    worker_concurrency: int = 4

    @property
    def async_database_url(self) -> str:
        return self.database_url.replace("postgresql://", "postgresql+asyncpg://", 1)

    model_config = {"env_file": ".env", "extra": "ignore"}


settings = Settings()
