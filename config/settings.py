from pydantic_settings import BaseSettings , SettingsConfigDict
from pydantic import Field

class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        env_ignore_empty=True
    )

    gemini_api_key : str = Field(
        ...,
        description="GEMINI API KEY for LLM and embeddings"
    )

    gemini_embedding_model : str = Field(
        default="gemini-embedding-2",
        description="GEMINI model used to generate the vector embeddings"
    )

    gemini_chat_model : str = Field(
        default="gemini-4-hydrogen",
        description="GEMINI model used for agent reasoning"
    )

    # langsmith_api_key : str = Field(
    #     ...,
    #     description="langsmith API Key for agent tracing"
    # )

    langsmith_project : str = Field(
        default="clinical_traial_intelligence",
        description="Langsimth project name"
    )

    langsmith_tracing_v2 : bool = Field(
        default=True,
        description="Enable langsmith tracing for all the agent runs",
    )

    gcp_project_id : str = Field(
        ...,
        description="GCP Project ID"
    )

    gcp_region : str  = Field(
        default="us-central",
        description= "GCP region for all the cloud resources"
    )

    gcs_bucket_name : str = Field(
        ...,
        description="Google cloud storage bucket"
    )

    db_host : str = Field(
        ...,
        description= "Cloud SQL host IP (local) or socket path (Cloud RUn)"
    )

    db_port : str = Field(
        default=5432,
        description="PostgreSQL port"
    )

    db_name : str = Field(
        default="clinical_trial_db",
        description="PostreSQL Database name"
    )

    db_user : str = Field(
        ...,
        description="PostgreSQL Database User",
    )

    db_password : str = Field(
        ...,
        description="PostgreSQL database password"
    )

    clinical_trials_base_url : str = Field(
        default="https://clinaltrials.gov",
        description="ClinicalTrials.govAPI V@ base url"
    )

    clinical_trials_page_size : int = Field(
        default=100,
        description="NUmber of studies to fetch per API page"
    )

    pubmed_base_url : str = Field(
        default="https://eutils.ncbi.nlm.nih.gov/entrez/eutils",
        description="Pubmed eutils API base url"
    )

    api_host : str = Field(
        default = "0.0.0.0",
        description="FastAPI host address"
    )

    api_port : str = Field(
        default=8000,
        description="FAST API Port",
    )

    api_env : str = Field(
        default="development",
        description="Environment name development or production"
    )

    @property
    def database_url(self) -> str :

        return (
            f"postgresql+asyncpg://"
            f"{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}"
            f"/{self.db_name}"
        )

    @property
    def is_production(self) ->bool:
        return self.api_env.lower() == "production"



settings = Settings()



