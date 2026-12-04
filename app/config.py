import re

from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url

_VALID_PG_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    MIGRATION_DATABASE_URL: str = ""
    DATABASE_URL: str = ""
    APP_DB_USER: str = "app_user"
    APP_DB_PASSWORD: str = ""
    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: str | None = None

    def resolve_app_db_credentials(self) -> tuple[str, str]:
        """Resolve runtime PostgreSQL role and password from settings/DATABASE_URL without hardcoding."""
        role = self.APP_DB_USER
        password = self.APP_DB_PASSWORD

        if self.DATABASE_URL:
            parsed = make_url(self.DATABASE_URL)
            if not role and parsed.username:
                role = parsed.username
            elif parsed.username and parsed.username != role:
                role = parsed.username
            if not password and parsed.password:
                password = parsed.password

        if not role or not _VALID_PG_IDENT.match(role):
            raise ValueError("Invalid APP_DB_USER identifier")
        if not password:
            raise ValueError(
                "APP_DB_PASSWORD or DATABASE_URL password must be configured"
            )
        return role, password


settings = Settings()
