from fastapi import APIRouter

HEALTH_PATH = "/health"

router = APIRouter(tags=["health"])


@router.get(HEALTH_PATH)
def health() -> dict[str, str]:
    return {"status": "ok"}
