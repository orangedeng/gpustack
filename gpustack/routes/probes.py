from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from gpustack.extension import resolve_version_info
from gpustack.server import db

# For processes that keep working without a database: workers have none, and
# usage-ingest buffers its reports until the database is back.
router = APIRouter()
# For the API server, which can hardly serve a request without its database.
server_router = APIRouter()


@router.get("/healthz")
@server_router.get("/healthz")
async def healthz():
    return "ok"


@router.get(
    "/readyz",
    responses={503: {"description": "The process is not ready yet"}},
)
async def readyz(request: Request):
    readiness_check = getattr(request.app.state, "readiness_check", None)
    if callable(readiness_check) and not readiness_check():
        return JSONResponse(status_code=503, content="not ready")
    return "ok"


@server_router.get(
    "/readyz",
    name="readyz",
    responses={503: {"description": "The database is unreachable"}},
)
async def server_readyz():
    if db.readiness is None or not await db.readiness.check():
        return JSONResponse(status_code=503, content="database unreachable")
    return "ok"


@router.get("/version")
@server_router.get("/version")
async def version():
    version, git_commit = resolve_version_info()
    return {"version": version, "git_commit": git_commit}
