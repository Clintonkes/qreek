from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from database.models import Base
from dotenv import load_dotenv
import os, uuid

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL environment variable is not set. Please configure it in your Railway project variables.")

if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql+asyncpg://", 1)
elif DATABASE_URL.startswith("postgresql://"):
    DATABASE_URL = DATABASE_URL.replace("postgresql://", "postgresql+asyncpg://", 1)

# Neon (and other hosts) put libpq-style params like ?sslmode=require&channel_binding=require
# in the URL. asyncpg doesn't accept those as keywords, so strip them and pass ssl explicitly.
from sqlalchemy.engine import make_url

_url = make_url(DATABASE_URL)
_sslmode = _url.query.get("sslmode")
_url = _url.difference_update_query(["sslmode", "channel_binding"])
DATABASE_URL = _url.render_as_string(hide_password=False)
_SSL_ARGS = {"ssl": "require"} if _sslmode and _sslmode != "disable" else {}
print(f"DB target: user={_url.username} host={_url.host} db={_url.database} ssl={bool(_SSL_ARGS)}", flush=True)


engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    pool_size=5,
    max_overflow=5,
    pool_pre_ping=True,
    pool_recycle=300,
    connect_args={
        "statement_cache_size": 0,
        "prepared_statement_cache_size": 0,
        "prepared_statement_name_func": lambda: f"__stmt_{uuid.uuid4().hex}__",
        **_SSL_ARGS,
    },
)

AsyncSessionLocal = sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def init_db():
    """
    Initializes the database by creating all tables defined in the SQLAlchemy models.
    """
    async with engine.begin() as conn:
        await conn.exec_driver_sql("SELECT pg_advisory_lock(774411)")
        try:
            await conn.run_sync(Base.metadata.create_all)
            await _ensure_ledger_columns(conn)
        finally:
            await conn.exec_driver_sql("SELECT pg_advisory_unlock(774411)")
    print("Database ready.")


async def _ensure_ledger_columns(conn):
    """
    Idempotently adds explicit payment ledger columns to existing databases.

    create_all() creates missing tables but does not alter already-created
    tables, so Railway/Supabase deployments need these ADD COLUMN IF NOT EXISTS
    statements before the API can insert the new ledger fields.
    """
    statements = [
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS pool_id VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS gross_amount DOUBLE PRECISION",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS qreek_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS provider_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS provider_settled_amount DOUBLE PRECISION",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS net_amount DOUBLE PRECISION",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS recipient_settled_amount DOUBLE PRECISION",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS tx_ref VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS provider_transaction_id VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS provider_checkout_url VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payment_description VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payer_name VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payer_phone VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS family_id VARCHAR",
        "CREATE INDEX IF NOT EXISTS ix_transactions_family_id ON transactions (family_id)",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_pool_id VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payout_fee DOUBLE PRECISION",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payout_status VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payout_reference VARCHAR",
        "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payout_error TEXT",
        "CREATE INDEX IF NOT EXISTS ix_transactions_reference ON transactions (reference)",
        "CREATE INDEX IF NOT EXISTS ix_transactions_pool_id ON transactions (pool_id)",
        "CREATE INDEX IF NOT EXISTS ix_transactions_tx_ref ON transactions (tx_ref)",
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_transactions_idempotency_key ON transactions (idempotency_key) WHERE idempotency_key IS NOT NULL",
        "CREATE TABLE IF NOT EXISTS payment_events (id VARCHAR PRIMARY KEY, provider VARCHAR DEFAULT 'flutterwave', reference VARCHAR, transaction_id VARCHAR, event_type VARCHAR NOT NULL, status VARCHAR, message TEXT, payload JSON, created_at TIMESTAMP WITHOUT TIME ZONE)",
        "CREATE INDEX IF NOT EXISTS ix_payment_events_reference ON payment_events (reference)",
        "CREATE INDEX IF NOT EXISTS ix_payment_events_created_at ON payment_events (created_at)",
        "ALTER TABLE payment_links ADD COLUMN IF NOT EXISTS family_id VARCHAR",
        "CREATE INDEX IF NOT EXISTS ix_payment_links_family_id ON payment_links (family_id)",
        "ALTER TABLE payment_links ADD COLUMN IF NOT EXISTS flutterwave_subaccount_id VARCHAR",
        "ALTER TABLE payment_links ADD COLUMN IF NOT EXISTS flutterwave_subaccount_status VARCHAR",
        "ALTER TABLE payment_links ADD COLUMN IF NOT EXISTS flutterwave_subaccount_error TEXT",
        "CREATE INDEX IF NOT EXISTS ix_payment_links_flutterwave_subaccount_id ON payment_links (flutterwave_subaccount_id)",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS gross_amount DOUBLE PRECISION",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS qreek_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS provider_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS tx_ref VARCHAR",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS provider_transaction_id VARCHAR",
        "ALTER TABLE pool_transactions ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR",
        "CREATE INDEX IF NOT EXISTS ix_pool_transactions_reference ON pool_transactions (reference)",
        "CREATE INDEX IF NOT EXISTS ix_pool_transactions_tx_ref ON pool_transactions (tx_ref)",
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_pool_transactions_idempotency_key ON pool_transactions (idempotency_key) WHERE idempotency_key IS NOT NULL",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS qreek_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS provider_fee DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS tx_ref VARCHAR",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS provider_transaction_id VARCHAR",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS payout_status VARCHAR",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS payout_reference VARCHAR",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS payout_error TEXT",
        "ALTER TABLE payroll_entries ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR",
        "CREATE INDEX IF NOT EXISTS ix_payroll_entries_reference ON payroll_entries (reference)",
        "CREATE INDEX IF NOT EXISTS ix_payroll_entries_tx_ref ON payroll_entries (tx_ref)",
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_payroll_entries_idempotency_key ON payroll_entries (idempotency_key) WHERE idempotency_key IS NOT NULL",
        "ALTER TABLE employees ADD COLUMN IF NOT EXISTS edit_token VARCHAR",
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_employees_edit_token ON employees (edit_token) WHERE edit_token IS NOT NULL",
        "ALTER TABLE employees ALTER COLUMN name DROP NOT NULL",
        "ALTER TABLE employees ALTER COLUMN bank_account DROP NOT NULL",
        "ALTER TABLE employees ALTER COLUMN bank_code DROP NOT NULL",
        "ALTER TABLE employees ALTER COLUMN bank_name DROP NOT NULL",
        "ALTER TABLE employees ALTER COLUMN salary DROP NOT NULL",
        "ALTER TABLE companies ADD COLUMN IF NOT EXISTS invite_token VARCHAR",
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_companies_invite_token ON companies (invite_token) WHERE invite_token IS NOT NULL",
        "UPDATE companies SET address = '' WHERE address IS NULL",
        "ALTER TABLE companies ALTER COLUMN address SET NOT NULL",
        "CREATE TABLE IF NOT EXISTS audit_log (id VARCHAR PRIMARY KEY, user_phone VARCHAR, event_type VARCHAR NOT NULL, ip_address VARCHAR, user_agent VARCHAR, detail TEXT, created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW())",
        "CREATE INDEX IF NOT EXISTS ix_audit_log_user_phone ON audit_log (user_phone)",
        "CREATE INDEX IF NOT EXISTS ix_audit_log_event_type ON audit_log (event_type)",
        "CREATE INDEX IF NOT EXISTS ix_audit_log_created_at ON audit_log (created_at)",
    ]
    for statement in statements:
        await conn.exec_driver_sql(statement)


async def get_db():
    """
    Dependency function that provides an asynchronous database session.
    Ensures the session is rolled back on error and closed after use.
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
