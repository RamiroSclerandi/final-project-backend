"""Integration-test harness: a real, ephemeral Postgres + PostgREST pair.

Applies the actual migrations and seed (never a rewritten copy of the
schema) against a bare `postgres:16` container, then serves it through a
real PostgREST container so tests exercise `SupabaseStore`/`MeasurementSink`
against the same HTTP interface the worker uses in production. A
Postgres-only harness would never catch a defect that lives in how
PostgREST reshapes a row (the `sensors.label` column) or in the write
semantics `supabase-py` gets over HTTP (a `source` NOT NULL violation, a
zero-row UPDATE returning 200) -- see tests/integration/test_supabase_store.py
and tests/integration/test_measurement_sink.py for the three production
defects this suite guards against.

Migration order: the base schema migration always applies first, then
01_simulate_cloud_default_exposure.sql reproduces the Supabase Cloud
platform default this bare image does not have for free, then every other
migration under supabase/migrations/ applies in filename order -- so a
later relation-exposure fix lands, and is asserted, on top of that simulated
default rather than before it. See tests/integration/test_relation_exposure.py.

Auth choice: supabase-py always sends `apikey`/`Authorization: Bearer <jwt>`
headers, and the worker always authenticates as `service_role` in
production. Rather than granting the anonymous role write access it should
never have (the real migration's RLS policies grant `authenticated` read
only, and no role an INSERT/UPDATE policy at all), PostgREST is configured
with a JWT secret and every test mints its own role-claim token signed with
it -- the same mechanism a real Supabase key uses, just minted locally
instead of issued by the platform.
"""

import base64
import hashlib
import hmac
import json
import re
import secrets
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from postgrest.exceptions import APIError
from supabase import Client, create_client
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from ingest.sink.supabase_sink import SupabaseStore

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SQL_DIR = Path(__file__).resolve().parent / "sql"
_MIGRATIONS_DIR = _REPO_ROOT / "supabase" / "migrations"
_BASE_MIGRATION_PATH = _MIGRATIONS_DIR / "20260909000000_initial_schema.sql"
_SEED_PATH = _REPO_ROOT / "supabase" / "seed.sql"

_POSTGRES_ALIAS = "postgres"
_POSTGREST_IMAGE = "postgrest/postgrest:v12.2.8"
_POSTGREST_PORT = 3000
_IDENTIFIER_PATTERN = re.compile(r"[a-z_][a-z0-9_]*")
_SCHEMA_RELOAD_TIMEOUT_S = 10.0
# PostgREST's own "not in the schema cache" errors: unknown function, unknown column.
_SCHEMA_CACHE_MISS_CODES = frozenset({"PGRST202", "PGRST204"})


def _run_sql_file(postgres: PostgresContainer, content: bytes, container_path: str) -> None:
    """Copy one SQL file into the Postgres container and apply it with `psql`.

    Runs inside the container itself instead of adding a Python Postgres
    driver dependency: bootstrap/migration/seed/roles are one-shot DDL the
    test process never needs to query directly.
    """
    postgres.copy_into_container(content, container_path)
    escaped_password = postgres.password.replace("'", "'\"'\"'")
    result = postgres.exec(
        [
            "sh",
            "-c",
            f"PGPASSWORD='{escaped_password}' psql --username {postgres.username} "
            f"--dbname {postgres.dbname} --host 127.0.0.1 -v ON_ERROR_STOP=1 -f {container_path}",
        ]
    )
    if result.exit_code != 0:
        raise RuntimeError(f"applying {container_path} failed:\n{result.output.decode()}")


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _mint_jwt(secret: str, role: str) -> str:
    """Mint a minimal HS256 JWT carrying a `role` claim, signed with `secret`.

    Hand-rolled instead of adding a JWT dependency: HS256 is a five-line
    HMAC, and this is the only place the suite needs one. This mirrors what
    a real Supabase `service_role` key is -- a JWT whose `role` claim
    PostgREST's configured JWT secret verifies and switches into.
    """
    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    now = int(time.time())
    claims = {
        "role": role,
        "iss": "ingest-worker-integration-tests",
        "iat": now,
        "exp": now + 3600,
    }
    payload = _b64url(json.dumps(claims, separators=(",", ":")).encode())
    signing_input = f"{header}.{payload}".encode()
    signature = hmac.new(secret.encode(), signing_input, hashlib.sha256).digest()
    return f"{header}.{payload}.{_b64url(signature)}"


@pytest.fixture(scope="session")
def _postgrest_endpoint() -> Iterator[tuple[str, str, PostgresContainer]]:
    """Start an ephemeral Postgres + PostgREST pair.

    Yields `(base_url, jwt_secret, postgres_container)`. The container
    reference is exposed so tests can read catalog state PostgREST does not
    serve over its data API, such as a relation's `reloptions` (see the
    `view_reloptions` fixture).

    Session-scoped: container startup dominates this suite's runtime, and
    every test uses a fresh device MAC / sensor tag / timestamp instead of a
    shared reset, so sharing the pair across tests is safe (see the
    `unique_mac` fixture).
    """
    jwt_secret = secrets.token_urlsafe(32)
    authenticator_password = secrets.token_urlsafe(24)

    with Network() as network:
        postgres = PostgresContainer("postgres:16", driver=None)
        postgres.with_network(network)
        postgres.with_network_aliases(_POSTGRES_ALIAS)
        with postgres:
            _run_sql_file(
                postgres,
                (_SQL_DIR / "00_bootstrap_auth.sql").read_bytes(),
                "/tmp/00_bootstrap_auth.sql",
            )
            _run_sql_file(postgres, _BASE_MIGRATION_PATH.read_bytes(), "/tmp/10_base_migration.sql")
            _run_sql_file(
                postgres,
                (_SQL_DIR / "01_simulate_cloud_default_exposure.sql").read_bytes(),
                "/tmp/11_simulate_cloud_default_exposure.sql",
            )
            later_migrations = sorted(
                p for p in _MIGRATIONS_DIR.glob("*.sql") if p != _BASE_MIGRATION_PATH
            )
            for index, migration_path in enumerate(later_migrations):
                _run_sql_file(
                    postgres, migration_path.read_bytes(), f"/tmp/12_migration_{index}.sql"
                )
            _run_sql_file(postgres, _SEED_PATH.read_bytes(), "/tmp/20_seed.sql")
            roles_sql = (
                (_SQL_DIR / "02_postgrest_roles.sql")
                .read_text()
                .replace("__AUTHENTICATOR_PASSWORD__", authenticator_password)
            )
            _run_sql_file(postgres, roles_sql.encode(), "/tmp/30_postgrest_roles.sql")

            postgrest = (
                DockerContainer(_POSTGREST_IMAGE)
                .with_network(network)
                .with_env(
                    "PGRST_DB_URI",
                    f"postgres://authenticator:{authenticator_password}"
                    f"@{_POSTGRES_ALIAS}:5432/{postgres.dbname}",
                )
                .with_env("PGRST_DB_SCHEMAS", "public")
                .with_env("PGRST_DB_ANON_ROLE", "anon")
                .with_env("PGRST_JWT_SECRET", jwt_secret)
                .with_exposed_ports(_POSTGREST_PORT)
                .waiting_for(HttpWaitStrategy(_POSTGREST_PORT, "/").for_status_code(200))
            )
            with postgrest:
                host = postgrest.get_container_host_ip()
                port = postgrest.get_exposed_port(_POSTGREST_PORT)
                yield f"http://{host}:{port}", jwt_secret, postgres


def _client_for_role(base_url: str, jwt_secret: str, role: str) -> Client:
    """Build a real `supabase.Client` carrying a minted `role` claim, against the live PostgREST.

    supabase-py always targets `<base_url>/rest/v1`, which only exists
    behind Supabase's Kong gateway. There is no gateway in this harness --
    PostgREST serves its API at the root -- so the lazily-built postgrest
    client is repointed at that root; `.table()`/`.postgrest` are otherwise
    untouched real supabase-py/postgrest-py code making real HTTP calls.
    """
    token = _mint_jwt(jwt_secret, role=role)
    client = create_client(base_url, token)
    client.rest_url = base_url  # type: ignore[assignment]
    return client


@pytest.fixture
def service_role_client(_postgrest_endpoint: tuple[str, str, PostgresContainer]) -> Client:
    """A real `supabase.Client`, authenticated as `service_role`, against the live PostgREST."""
    base_url, jwt_secret, _postgres = _postgrest_endpoint
    return _client_for_role(base_url, jwt_secret, role="service_role")


@pytest.fixture
def anon_client(_postgrest_endpoint: tuple[str, str, PostgresContainer]) -> Client:
    """A real `supabase.Client`, authenticated as `anon`, against the live PostgREST."""
    base_url, jwt_secret, _postgres = _postgrest_endpoint
    return _client_for_role(base_url, jwt_secret, role="anon")


@pytest.fixture
def authenticated_client(_postgrest_endpoint: tuple[str, str, PostgresContainer]) -> Client:
    """A real `supabase.Client`, authenticated as `authenticated`, against the live PostgREST."""
    base_url, jwt_secret, _postgres = _postgrest_endpoint
    return _client_for_role(base_url, jwt_secret, role="authenticated")


@pytest.fixture
def view_reloptions(query_scalar: Callable[[str], str]) -> Callable[[str], str]:
    """Return a function reading a relation's `reloptions` via `psql`.

    PostgREST only serves the `public` schema's data API, never
    `pg_catalog`, so a reloption like `security_invoker` is unreachable
    through any `Client` fixture above -- this reads it directly from the
    same Postgres container, the same way `_run_sql_file` applies DDL.
    """

    def _read(relname: str) -> str:
        # psql -c has no parameter binding, so the name is allowlisted before
        # it is interpolated into the literal.
        if not _IDENTIFIER_PATTERN.fullmatch(relname):
            raise ValueError(f"relname must be a lowercase SQL identifier, got {relname!r}")
        return query_scalar(
            f"SELECT coalesce(reloptions::text, '') FROM pg_class WHERE relname = '{relname}'"
        )

    return _read


@pytest.fixture
def query_scalar(
    _postgrest_endpoint: tuple[str, str, PostgresContainer],
) -> Callable[[str], str]:
    """Return a function running one read-only SQL query via `psql` and returning its output.

    For catalog state PostgREST does not serve (e.g. `pg_publication_tables`).
    Pass constant queries only. The SQL is one argv element run without a
    shell, so quoting is safe, but there is no parameter binding: never
    build it from variable input.
    """
    _base_url, _jwt_secret, postgres = _postgrest_endpoint

    def _query(sql: str) -> str:
        result = postgres.exec(
            [
                "env",
                f"PGPASSWORD={postgres.password}",
                "psql",
                "--username",
                postgres.username,
                "--dbname",
                postgres.dbname,
                "--host",
                "127.0.0.1",
                "-tAc",
                sql,
            ]
        )
        if result.exit_code != 0:
            raise RuntimeError(f"query failed: {sql}\n{result.output.decode()}")
        return result.output.decode().strip()

    return _query


@pytest.fixture
def store(service_role_client: Client) -> SupabaseStore:
    """The `SupabaseStore` under test, wrapping the real PostgREST-backed client."""
    return SupabaseStore(service_role_client, source="hivemq")


@pytest.fixture
def unique_mac() -> str:
    """A fresh 12-hex-char uppercase MAC, satisfying `devices_mac_format` and unique per test."""
    return secrets.token_hex(6).upper()


@pytest.fixture
def apply_sql(
    _postgrest_endpoint: tuple[str, str, PostgresContainer],
) -> Callable[[Path], None]:
    """Return a function applying one SQL file to the live database, e.g. a rollback script."""
    _base_url, _jwt_secret, postgres = _postgrest_endpoint

    def apply(path: Path) -> None:
        _run_sql_file(postgres, path.read_bytes(), f"/tmp/{path.name}")

    return apply


@pytest.fixture
def wait_for_postgrest() -> Callable[[Callable[[], object], bool], None]:
    """Return a function polling an API call until PostgREST serves it, or stops serving it.

    Each migration and rollback ends with `NOTIFY pgrst`, and the schema cache
    reloads asynchronously. A rollback test must wait for the rollback's reload
    before reapplying: otherwise a probe can pass on the stale pre-rollback
    cache, and the rollback's late reload hides the object from the next test.

    Only a schema-cache miss counts as "stopped serving". Any other error, such
    as Postgres' own "does not exist", also happens while the cache is stale.
    The probe must therefore consult the cache: an RPC or a write does, but a
    `select` of a column does not.
    """

    def wait(probe: Callable[[], object], serves: bool) -> None:
        deadline = time.monotonic() + _SCHEMA_RELOAD_TIMEOUT_S
        while True:
            served: bool | None
            try:
                probe()
                served = True
            except APIError as error:
                served = False if error.code in _SCHEMA_CACHE_MISS_CODES else None
            if served is serves:
                return
            if time.monotonic() >= deadline:
                state = "serve" if serves else "stop serving"
                raise TimeoutError(f"PostgREST did not {state} the probed call in time")
            time.sleep(0.2)

    return wait
