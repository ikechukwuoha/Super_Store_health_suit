import uuid
from typing import Literal

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "Superstore Health Suite API"
    database_url: str = "sqlite+aiosqlite:///./superstore.db"
    environment: str = "development"
    jwt_secret: str = "change-this-secret-before-production"
    access_token_minutes: int = 30
    refresh_token_days: int = 14
    # A public browser hosted on a different site (for example Vercel calling
    # a temporary HTTPS ngrok API) needs a cross-site refresh cookie. Keep the
    # safer browser default unless a deployment explicitly opts in.
    refresh_cookie_secure: bool | None = None
    refresh_cookie_samesite: Literal["lax", "strict", "none"] = "lax"
    refresh_cookie_path: str = "/api/v1/auth"
    # The API is both the only token issuer and verifier. A single fixed
    # symmetric algorithm eliminates algorithm-confusion configuration paths.
    jwt_algorithm: Literal["HS256"] = "HS256"
    jwt_issuer: str = "superstore-health-suite-api"
    jwt_audience: str = "superstore-health-suite-api"
    auto_create_schema: bool = True
    sync_worker_interval_seconds: float = 5.0
    sync_worker_batch_size: int = 50
    maintenance_interval_seconds: float = 86400.0
    edge_mode: bool = False
    edge_cloud_url: str = ""
    edge_node_id: str = ""
    edge_node_secret: str = ""
    edge_branch_ids: str = ""
    edge_agent_interval_seconds: float = 30.0
    edge_backup_directory: str = "./backups/store-node"
    edge_backup_interval_seconds: float = 86400.0
    edge_local_backup_interval_seconds: float = 1800.0
    edge_local_backup_keep_count: int = 12
    edge_backup_pg_dump_path: str = "pg_dump"
    edge_backup_s3_bucket: str = ""
    edge_backup_s3_region: str = ""
    edge_backup_s3_endpoint_url: str = ""
    edge_backup_s3_access_key_id: str = ""
    edge_backup_s3_secret_access_key: str = ""
    edge_backup_s3_prefix: str = "store-node-backups"
    edge_backup_upload_url_ttl_seconds: int = 900
    edge_backup_storage_path: str = "./backups/store-node-cloud"
    edge_backup_max_bytes: int = 10 * 1024 * 1024 * 1024
    edge_update_directory: str = "./updates/store-node"
    store_app_version: str = "0.1.0"
    login_max_attempts: int = 5
    login_lockout_minutes: int = 15
    # Security tokens (password reset, email verification) must never be
    # disclosed in an HTTP response by default; doing so turns password reset
    # into an unauthenticated account-takeover on any internet-facing API.
    # Opt in explicitly for local, loopback-only development.
    expose_dev_tokens: bool = False
    mfa_encryption_key: str = ""
    tenant_secret_encryption_key: str = ""
    rate_limit_per_minute: int = 60
    auth_rate_limit_per_minute: int = 10
    audit_retention_days: int = 2555
    backup_directory: str = "./backups"
    redis_url: str = ""
    allowed_hosts: str = "*"
    cors_origins: str = ""
    metrics_token: str = ""
    paystack_secret_key: str = ""
    stripe_secret_key: str = ""
    stripe_webhook_secret: str = ""
    license_payment_success_url: str = "http://localhost:3000/billing/status"
    license_payment_cancel_url: str = "http://localhost:3000/subscribe"
    password_reset_url: str = "http://localhost:3000/reset-password"
    email_verification_url: str = "http://localhost:3000/verify-email"
    # Communication-provider secrets belong to the deployment, never to a
    # tenant's settings record.  Tenants may choose from providers that this
    # deployment has explicitly configured.
    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_from_number: str = ""
    # Exact public HTTPS callback URL used for Twilio delivery receipts.  It
    # doubles as the signature-validation URL, so proxy host rewrites cannot
    # weaken webhook authentication.
    twilio_status_callback_url: str = ""
    termii_api_key: str = ""
    termii_sender_id: str = ""
    termii_channel: str = "generic"
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_username: str = ""
    smtp_password: str = ""
    smtp_from_email: str = ""
    smtp_use_tls: bool = True
    sendgrid_api_key: str = ""
    sendgrid_from_email: str = ""

    @model_validator(mode="after")
    def validate_store_node_configuration(self):
        """Fail closed when a deployment declares itself an offline store node.

        SQLite is fine for a developer's cloud-mode sandbox, but it is not a
        durable multi-user store-node database.  The edge agent separately
        verifies its cloud credentials because the local API can start before
        the agent is enrolled.
        """
        if not self.edge_mode:
            return self
        if not self.database_url.startswith(("postgresql://", "postgresql+asyncpg://")):
            raise ValueError("EDGE_MODE requires a store-local PostgreSQL DATABASE_URL")
        branch_ids = [value.strip() for value in self.edge_branch_ids.split(",") if value.strip()]
        if not branch_ids:
            raise ValueError("EDGE_MODE requires one or more EDGE_BRANCH_IDS")
        try:
            for branch_id in branch_ids:
                uuid.UUID(branch_id)
        except ValueError as error:
            raise ValueError("EDGE_BRANCH_IDS must be comma-separated UUIDs") from error
        return self

    @model_validator(mode="after")
    def validate_production_configuration(self):
        """Reject the development defaults before a public API can start."""
        # Store nodes are private, separately provisioned deployments with a
        # deliberately narrower configuration contract above.  These checks
        # protect the public cloud API only.
        if not self.refresh_cookie_path.startswith("/"):
            raise ValueError("REFRESH_COOKIE_PATH must start with /")
        if self.environment.lower() != "production" or self.edge_mode:
            if self.refresh_cookie_samesite == "none" and not self.refresh_cookie_secure:
                raise ValueError("REFRESH_COOKIE_SAMESITE=none requires REFRESH_COOKIE_SECURE=true")
            return self
        errors: list[str] = []
        if self.auto_create_schema:
            errors.append("AUTO_CREATE_SCHEMA must be false")
        if not self.database_url.startswith(("postgresql://", "postgresql+asyncpg://")):
            errors.append("DATABASE_URL must use PostgreSQL")
        if len(self.jwt_secret) < 32 or self.jwt_secret == "change-this-secret-before-production":
            errors.append("JWT_SECRET must be a non-default value of at least 32 characters")
        if not self.mfa_encryption_key:
            errors.append("MFA_ENCRYPTION_KEY must be configured")
        if not self.tenant_secret_encryption_key:
            errors.append("TENANT_SECRET_ENCRYPTION_KEY must be configured")
        if self.expose_dev_tokens:
            errors.append("EXPOSE_DEV_TOKENS must be false")
        if not self.redis_url:
            errors.append("REDIS_URL must be configured")
        if not self.metrics_token:
            errors.append("METRICS_TOKEN must be configured")
        if not self.allowed_hosts or self.allowed_hosts == "*":
            errors.append("ALLOWED_HOSTS must be restricted")
        if "https://" not in self.cors_origins:
            errors.append("CORS_ORIGINS must contain explicit HTTPS origins")
        if self.refresh_cookie_samesite == "none" and not (
            self.refresh_cookie_secure if self.refresh_cookie_secure is not None else True
        ):
            errors.append("REFRESH_COOKIE_SAMESITE=none requires REFRESH_COOKIE_SECURE=true")
        if self.twilio_status_callback_url and not self.twilio_status_callback_url.startswith("https://"):
            errors.append("TWILIO_STATUS_CALLBACK_URL must use HTTPS")
        for name, value in (("PASSWORD_RESET_URL", self.password_reset_url),
                            ("EMAIL_VERIFICATION_URL", self.email_verification_url)):
            if not value.startswith("https://"):
                errors.append(f"{name} must use HTTPS")
        if errors:
            raise ValueError("Production configuration invalid: " + "; ".join(errors))
        return self

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
