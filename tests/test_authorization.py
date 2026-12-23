import time
import unittest
from uuid import uuid4

import jwt

from app.authorization import (
  AuthorizationError,
  validate_token,
)

from app.config import (
  RMS_JWT_SECRET,
  RMS_JWT_ISSUER,
  RMS_JWT_AUDIENCE,
)


class AuthorizationTests(unittest.TestCase):

  def setUp(self):
    now = int(time.time())

    self.aviator_id = str(uuid4())

    self.claims = {
      "iss": RMS_JWT_ISSUER,
      "aud": RMS_JWT_AUDIENCE,
      "sub": "123",
      "iat": now,
      "exp": now + 60,
      "scope": "aviator",
      "aviator_id": self.aviator_id,
    }

  def encode(self, secret=RMS_JWT_SECRET, algorithm="HS256"):
    return jwt.encode(
      self.claims,
      secret,
      algorithm=algorithm,
    )

  def assert_rejected(self):
    with self.assertRaises(AuthorizationError):
      validate_token(self.encode())

  def test_valid_aviator(self):
    authorization = validate_token(self.encode())

    self.assertEqual(authorization.user_id, "123")
    self.assertEqual(authorization.scope, "aviator")
    self.assertEqual(authorization.aviator_id, self.aviator_id)

  def test_valid_installation(self):
    self.claims["scope"] = "installation"
    del self.claims["aviator_id"]

    authorization = validate_token(self.encode())

    self.assertEqual(authorization.user_id, "123")
    self.assertEqual(authorization.scope, "installation")
    self.assertIsNone(authorization.aviator_id)

  def test_invalid_signature(self):
    with self.assertRaises(AuthorizationError):
      validate_token(self.encode(secret="x" * 64))

  def test_invalid_algorithm(self):
    with self.assertRaises(AuthorizationError):
      validate_token(self.encode(algorithm="HS512"))

  def test_unsigned_token(self):
    token = jwt.encode(
      self.claims,
      key=None,
      algorithm="none",
    )

    with self.assertRaises(AuthorizationError):
      validate_token(token)

  def test_invalid_issuer(self):
    self.claims["iss"] = "unauthorized-issuer"
    self.assert_rejected()

  def test_invalid_audience(self):
    self.claims["aud"] = "unauthorized-audience"
    self.assert_rejected()

  def test_multiple_audiences(self):
    self.claims["aud"] = [
      RMS_JWT_AUDIENCE,
      "another-service",
    ]
    self.assert_rejected()

  def test_expired_token(self):
    now = int(time.time())

    self.claims["iat"] = now - 120
    self.claims["exp"] = now - 60

    self.assert_rejected()

  def test_future_issued_at(self):
    now = int(time.time())

    self.claims["iat"] = now + 60
    self.claims["exp"] = now + 120

    self.assert_rejected()

  def test_invalid_validity_period(self):
    self.claims["exp"] = self.claims["iat"]
    self.assert_rejected()

  def test_invalid_timestamp_type(self):
    self.claims["iat"] = str(self.claims["iat"])
    self.assert_rejected()

  def test_missing_required_claims(self):
    original = self.claims.copy()

    for claim in ("iss", "aud", "sub", "iat", "exp", "scope"):
      with self.subTest(claim=claim):
        self.claims = original.copy()
        del self.claims[claim]
        self.assert_rejected()

  def test_invalid_user_identifier(self):
    self.claims["sub"] = ""
    self.assert_rejected()

  def test_invalid_user_identifier_type(self):
    self.claims["sub"] = 123
    self.assert_rejected()

  def test_invalid_scope(self):
    self.claims["scope"] = "administrator"
    self.assert_rejected()

  def test_missing_aviator_identifier(self):
    del self.claims["aviator_id"]
    self.assert_rejected()

  def test_invalid_aviator_identifier(self):
    self.claims["aviator_id"] = "invalid-uuid"
    self.assert_rejected()

  def test_nil_aviator_identifier(self):
    self.claims["aviator_id"] = (
      "00000000-0000-0000-0000-000000000000"
    )
    self.assert_rejected()

  def test_noncanonical_aviator_identifier(self):
    self.claims["aviator_id"] = self.aviator_id.upper()
    self.assert_rejected()

  def test_ambiguous_installation_scope(self):
    self.claims["scope"] = "installation"
    self.assert_rejected()

  def test_empty_token(self):
    with self.assertRaises(AuthorizationError):
      validate_token("")

  def test_malformed_token(self):
    with self.assertRaises(AuthorizationError):
      validate_token("invalid-token")


if __name__ == "__main__":
  unittest.main()
