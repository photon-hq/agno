"""The boundary with Photon's SDK, photonhq-api: the input model and method of each operation, the
JSON form of its results, and the stable tool error for anything a step raises."""

from collections.abc import Mapping
from typing import Any

import httpx
import photon_api.rpc_generated as rpc
from photon_api import ApiError, PhotonError, ResponseValidationError
from pydantic import ValidationError

from agno_photon._results import PhotonToolError

_VERSION_ERRORS = ("INVALID_API_VERSION", "RETIRED_API_VERSION")


def input_model(operation: str) -> Any:
    name = "".join(part.capitalize() for part in operation.rsplit(".", 1)[-1].split("_")) + "Input"
    return getattr(rpc, name)


def sdk_method(projects: Any, operation: str) -> Any:
    target = projects
    for name in operation.split("."):
        target = getattr(target, name)
    return target


def dump(result: Any) -> Any:
    if result is None or isinstance(result, bytes):
        return result
    return result.model_dump(mode="json", by_alias=True)


def supported_versions(problem: Any) -> tuple[str, ...] | None:
    """The API dates listed by a problem document that refuses the requested date, if it lists them."""
    if not isinstance(problem, Mapping) or problem.get("code") not in _VERSION_ERRORS:
        return None
    dates = problem.get("supportedVersions")
    if not isinstance(dates, list) or not dates or not all(isinstance(value, str) for value in dates):
        return None
    return tuple(dates)


def to_tool_error(error: Exception) -> PhotonToolError:
    """Map any failure of a step to the stable error shape the tools return."""
    if isinstance(error, PhotonToolError):
        return error
    if isinstance(error, ApiError):
        body = error.body if isinstance(error.body, dict) else {}
        code = body.get("code") or f"HTTP_{error.status}"
        message = body.get("detail") or body.get("title") or str(error)
        issues = [issue.get("message") for issue in body.get("issues") or [] if isinstance(issue, dict)]
        if any(issues):
            message = f"{message}: " + "; ".join(issue for issue in issues if issue)
        hint = body.get("remediation")
        dates = supported_versions(body)
        if dates:
            hint = (
                f"{hint + ' ' if hint else ''}Photon supports the API dates {', '.join(dates)}. "
                "Pass one as PhotonClient(api_version=...) or PHOTON_API_VERSION."
            )
        return PhotonToolError(code, message, hint=hint, status=error.status, request_id=error.request_id)
    if isinstance(error, ResponseValidationError):
        # A 2xx whose body the SDK cannot read: the request may well have succeeded, so retrying blindly
        # could repeat it. Not a transport failure.
        return PhotonToolError("RESPONSE_INVALID", str(error), request_id=error.request_id)
    if isinstance(error, PhotonError):
        return PhotonToolError("TRANSPORT_ERROR", str(error), request_id=error.request_id)
    if isinstance(error, ValidationError):
        return PhotonToolError(
            "INVALID_INPUT", f"The arguments do not match the Photon API: {error.errors()[0]['msg']}"
        )
    if isinstance(error, httpx.HTTPError):
        return PhotonToolError("ATTACHMENT_FETCH_FAILED", "Could not download the attachment URL.")
    return PhotonToolError("CLIENT_ERROR", f"{type(error).__name__}: {error}")
