from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute


class _RedactedValidationRoute(APIRoute):
    """Drop rejected input values from 422 bodies so secrets and identities are never echoed."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def redacted_handler(request: Request) -> Response:
            try:
                return await handler(request)
            except RequestValidationError as exc:
                errors = [
                    {key: value for key, value in error.items() if key not in {"input", "ctx"}}
                    for error in exc.errors()
                ]
                for error in errors:
                    if error["type"] == "extra_forbidden":
                        error["loc"] = error["loc"][:-1]
                raise RequestValidationError(errors) from None

        return redacted_handler
