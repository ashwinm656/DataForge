"""Pytest fixtures for the DATAFORGE backend.

`api` / `authed_api` hit a running server (BACKEND_URL); `app_client` runs the app
in-process against an isolated test database.
"""

import os

import httpx
import pytest
import pytest_asyncio

BACKEND_URL = os.environ.get("BACKEND_URL", "http://localhost:8001")
API_URL = f"{BACKEND_URL}/api"


def api_url(path: str = "") -> str:
    """Absolute URL for an /api route: api_url("/status") -> http://localhost:8001/api/status."""
    return f"{API_URL}{path}"


@pytest.fixture(scope="session")
def backend_url() -> str:
    return BACKEND_URL


@pytest.fixture
def client():
    """Sync httpx client rooted at /api — the default for endpoint tests.

    Example:
        def test_status(client):
            assert client.get("/status").status_code == 200
    """
    with httpx.Client(base_url=API_URL, timeout=30.0) as c:
        yield c


@pytest_asyncio.fixture
async def aclient():
    """Async variant, for tests that also await motor/backend helpers directly."""
    async with httpx.AsyncClient(base_url=API_URL, timeout=30.0) as c:
        yield c


# --- app-specific fixtures below this line ---

# In-process tests run against an isolated database: in-memory Mongo by default,
# or a real mongod in CI via DATAFORGE_TEST_MONGO_URL. Forced (not setdefault) so a
# developer's MONGO_URL can never be wiped by a test run.
import shutil  # noqa: E402
import sys  # noqa: E402
import tempfile  # noqa: E402
from pathlib import Path  # noqa: E402

os.environ["MONGO_URL"] = os.environ.get("DATAFORGE_TEST_MONGO_URL", "mongomock://pytest")
os.environ["DB_NAME"] = os.environ.get("DATAFORGE_TEST_DB_NAME", "dataforge_pytest")
_LAKE = Path(tempfile.mkdtemp(prefix="dataforge-lake-"))
os.environ["DATAFORGE_LAKE_URI"] = str(_LAKE)
os.environ["MLFLOW_TRACKING_URI"] = f"sqlite:///{_LAKE / 'mlflow.db'}"
os.environ["MLFLOW_ARTIFACT_ROOT"] = str(_LAKE / "mlartifacts")
os.environ.setdefault("DATAFORGE_SERVICE_TOKEN", "test-service-token-0123456789abcdef")
os.environ.pop("LLM_API_KEY", None)  # deterministic fallbacks in tests
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from lib.settings import reset_settings  # noqa: E402

reset_settings()


def _spark_available() -> bool:
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False
    return shutil.which("java") is not None


SPARK_OK = _spark_available()


def pytest_collection_modifyitems(config, items):
    skip_spark = pytest.mark.skip(reason="PySpark/Java not available")
    skip_kafka = pytest.mark.skip(reason="set DATAFORGE_TEST_KAFKA_BOOTSTRAP to run against a broker")
    skip_wh = pytest.mark.skip(reason="set DATAFORGE_TEST_WAREHOUSE_URL to run against PostgreSQL")
    skip_live = pytest.mark.skip(reason="set DATAFORGE_TEST_LIVE=1 to hit the running backend")
    for item in items:
        if "spark" in item.keywords and not SPARK_OK:
            item.add_marker(skip_spark)
        if "kafka" in item.keywords and not os.environ.get("DATAFORGE_TEST_KAFKA_BOOTSTRAP"):
            item.add_marker(skip_kafka)
        if "warehouse" in item.keywords and not os.environ.get("DATAFORGE_TEST_WAREHOUSE_URL"):
            item.add_marker(skip_wh)
        if "live" in item.keywords and not os.environ.get("DATAFORGE_TEST_LIVE"):
            item.add_marker(skip_live)


async def reset_db() -> None:
    from lib.db import db

    for name in await db.list_collection_names():
        await db.drop_collection(name)


async def seed_small(scenario: str = "baseline", orders: int = 2500, seed: str = "pytest") -> None:
    """Deterministic small enterprise → stream → bronze → pipeline (current engine)."""
    from datetime import datetime, timezone

    from engine import medallion, stream
    from engine.generator import EnterpriseGenerator, GenConfig

    await stream.ensure_capped()
    gen = EnterpriseGenerator(GenConfig(scenario=scenario, seed=seed, num_customers=260, num_products=50,
                                        num_suppliers=8, num_orders=orders, window_days=120),
                              now=datetime.now(timezone.utc))
    await stream.publish_events(gen.generate()["events"])
    while await stream.drain(5000):
        pass
    await medallion.run_pipeline(trigger="pytest", full=True)


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def seeded_platform():
    """Module-scoped seeded dataset (pandas engine) for analytics / ML / agent tests."""
    os.environ["DATAFORGE_PROCESSING_ENGINE"] = "pandas"
    reset_settings()
    await reset_db()
    await seed_small()
    yield


@pytest_asyncio.fixture
async def app_client():
    """In-process ASGI client with the service token (no live server, no Clerk)."""
    from server import app

    transport = httpx.ASGITransport(app=app)
    headers = {"Authorization": f"Bearer {os.environ['DATAFORGE_SERVICE_TOKEN']}"}
    async with httpx.AsyncClient(transport=transport, base_url="http://test/api", headers=headers, timeout=120) as c:
        yield c
