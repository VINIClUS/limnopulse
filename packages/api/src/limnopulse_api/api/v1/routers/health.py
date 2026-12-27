from fastapi import APIRouter, HTTPException

from limnopulse_core.adapters.stripe_billing import api_version_matches

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz() -> dict[str, str]:
    if not api_version_matches():
        raise HTTPException(status_code=503, detail="billing_api_version_mismatch")
    return {"status": "ready"}
