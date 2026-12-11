"""DATAFORGE — Enterprise Data Simulation & Intelligence System.

FastAPI bootstrap: routes live on `api_router` (prefix /api) and resource routers
are folded into it; `app.include_router(api_router)` stays the last router call.
"""

import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, APIRouter
from pydantic import BaseModel, Field
from starlette.middleware.cors import CORSMiddleware
from typing import List

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / '.env')

from lib.db import client, db, ensure_indexes

# Safety net: any stray Mongo ObjectId serializes as a string instead of failing a response.
from bson import ObjectId  # noqa: E402
from fastapi.encoders import ENCODERS_BY_TYPE  # noqa: E402
ENCODERS_BY_TYPE[ObjectId] = str

try:  # launched as `backend.server` (the default)
    from backend.clerk_auth import clerk_router
    from backend.engine import runtime
except ModuleNotFoundError:  # launched from inside backend/ as `server`
    from clerk_auth import clerk_router
    from engine import runtime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.index_task = asyncio.create_task(ensure_indexes())
    try:
        await runtime.start()
    except Exception:
        logger.exception("runtime start failed (platform still serves; loops retry)")
    yield
    await runtime.stop()
    app.state.index_task.cancel()
    with suppress(asyncio.CancelledError):
        await app.state.index_task
    client.close()


app = FastAPI(lifespan=lifespan, title="DATAFORGE — Enterprise Data Simulation & Intelligence System")

api_router = APIRouter(prefix="/api")


# --- platform status probe ---
class StatusCheck(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    client_name: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class StatusCheckCreate(BaseModel):
    client_name: str


@api_router.get("/")
async def root():
    return {"message": "DATAFORGE Enterprise Data Simulation & Intelligence System"}


@api_router.get("/health")
async def health():
    """Unauthenticated liveness probe for Docker / Azure Container Apps."""
    return {"status": "ok"}


@api_router.post("/status", response_model=StatusCheck)
async def create_status_check(input: StatusCheckCreate):
    status_dict = input.model_dump()
    status_obj = StatusCheck(**status_dict)
    _ = await db.status_checks.insert_one(status_obj.model_dump())
    return status_obj


@api_router.get("/status", response_model=List[StatusCheck])
async def get_status_checks():
    status_checks = await db.status_checks.find().to_list(1000)
    return [StatusCheck(**status_check) for status_check in status_checks]


# --- resource routers ---
from routers.factory import router as factory_router  # noqa: E402
from routers.pipelines import router as pipelines_router  # noqa: E402
from routers.twin import router as twin_router  # noqa: E402
from routers.analytics import router as analytics_router  # noqa: E402
from routers.simulator import router as simulator_router  # noqa: E402
from routers.xai import router as xai_router  # noqa: E402
from routers.graph import router as graph_router  # noqa: E402
from routers.mllab import router as mllab_router  # noqa: E402
from routers.dataops import router as dataops_router  # noqa: E402
from routers.ops import router as ops_router  # noqa: E402
from routers.reports import router as reports_router  # noqa: E402
from routers.platform import router as platform_router  # noqa: E402
from routers.datascience import router as datascience_router  # noqa: E402
from routers.mlops import router as mlops_router  # noqa: E402
from routers.ai import router as ai_router  # noqa: E402
from routers.recovery import router as recovery_router  # noqa: E402
from fastapi import Depends  # noqa: E402
from clerk_auth import require_user  # noqa: E402

# Every DATAFORGE data route requires a signed-in operator (Clerk session).
_auth = [Depends(require_user)]
for _r in (factory_router, pipelines_router, twin_router, analytics_router, simulator_router,
           xai_router, graph_router, mllab_router, dataops_router, ops_router, reports_router,
           platform_router, datascience_router, mlops_router, ai_router, recovery_router):
    api_router.include_router(_r, dependencies=_auth)

app.include_router(clerk_router)  # /api/clerk/config and /api/__clerk/*
app.include_router(api_router)

app.add_middleware(
    CORSMiddleware,
    allow_credentials=True,
    allow_origins=os.environ.get('CORS_ORIGINS', '*').split(','),
    allow_methods=["*"],
    allow_headers=["*"],
)


# --- single-service deploy (Render): serve the built React app from FastAPI -----------
# The Render Dockerfile copies the Vite build into backend/static. Locally (no folder)
# this block is skipped and nginx / Vite serve the frontend as before.
_FRONTEND_DIST = Path(os.environ.get("FRONTEND_DIST", str(Path(__file__).parent / "static")))
if (_FRONTEND_DIST / "index.html").is_file():
    from fastapi import HTTPException
    from fastapi.responses import FileResponse

    _DIST_ROOT = _FRONTEND_DIST.resolve()

    @app.get("/{full_path:path}", include_in_schema=False)
    async def serve_frontend(full_path: str):
        if full_path.startswith("api/") or full_path == "api":
            raise HTTPException(status_code=404, detail="Not Found")
        target = (_DIST_ROOT / full_path).resolve()
        if full_path and target.is_file() and _DIST_ROOT in target.parents:
            return FileResponse(target)
        return FileResponse(_DIST_ROOT / "index.html")  # SPA routes (/overview, /governance…)
