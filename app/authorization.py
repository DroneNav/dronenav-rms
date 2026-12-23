from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

import jwt

from app.config import (
  RMS_JWT_SECRET,
  RMS_JWT_ISSUER,
  RMS_JWT_AUDIENCE,
)


class AuthorizationError(Exception):
  """RMS subscription authorization failed."""


@dataclass(frozen=True)
class SubscriptionAuthorization:
  user_id: str
  scope: str
  aviator_id: str | None


def validate_token(token: str) -> SubscriptionAuthorization:
  """Validate a JWT and resolve its authorized subscription scope."""

  if not isinstance(token, str) or not token.strip():
    raise AuthorizationError("Missing authorization token")

  try:
    claims = jwt.decode(
      token,
      RMS_JWT_SECRET,
      algorithms=["HS256"],
      issuer=RMS_JWT_ISSUER,
      audience=RMS_JWT_AUDIENCE,
      options={
        "require": [
          "iss",
          "aud",
          "sub",
          "iat",
          "exp",
          "scope",
        ],
        "verify_signature": True,
        "verify_exp": True,
        "verify_iat": True,
        "verify_iss": True,
        "verify_aud": True,
        "strict_aud": True,
      },
    )

  except (jwt.InvalidTokenError, ValueError, TypeError, OverflowError) as exc:
    raise AuthorizationError("Invalid authorization token") from exc

  user_id = claims["sub"]
  scope = claims["scope"]

  if not isinstance(user_id, str) or not user_id.strip():
    raise AuthorizationError("Invalid user identifier")

  if (
    type(claims["iat"]) is not int
    or type(claims["exp"]) is not int
    or claims["exp"] <= claims["iat"]
  ):
    raise AuthorizationError("Invalid token validity period")

  if scope == "installation":
    if "aviator_id" in claims:
      raise AuthorizationError("Ambiguous subscription scope")

    return SubscriptionAuthorization(
      user_id=user_id,
      scope=scope,
      aviator_id=None,
    )

  if scope == "aviator":
    aviator_id = claims.get("aviator_id")

    if not isinstance(aviator_id, str):
      raise AuthorizationError("Missing or invalid Aviator identifier")

    try:
      parsed_id = UUID(aviator_id)

    except ValueError as exc:
      raise AuthorizationError("Invalid Aviator identifier") from exc

    if parsed_id.int == 0 or str(parsed_id) != aviator_id:
      raise AuthorizationError("Invalid Aviator identifier")

    return SubscriptionAuthorization(
      user_id=user_id,
      scope=scope,
      aviator_id=aviator_id,
    )

  raise AuthorizationError("Invalid subscription scope")
