import os
from pathlib import Path
from urllib.parse import urlsplit
from dotenv import load_dotenv


APP_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(APP_ROOT / ".env", interpolate=False)


def required_env(name: str) -> str:
  value = os.environ.get(name)

  if value is None or not value.strip():
    raise RuntimeError(f"Missing required configuration: {name}")

  return value


RABBITMQ_HOST = required_env("RABBITMQ_HOST")
RABBITMQ_PORT = int(required_env("RABBITMQ_PORT"))
RABBITMQ_VHOST = required_env("RABBITMQ_VHOST")
RABBITMQ_USERNAME = required_env("RABBITMQ_USERNAME")
RABBITMQ_PASSWORD = required_env("RABBITMQ_PASSWORD")


RMS_JWT_SECRET = required_env("RMS_JWT_SECRET")
RMS_JWT_ISSUER = required_env("RMS_JWT_ISSUER")
RMS_JWT_AUDIENCE = required_env("RMS_JWT_AUDIENCE")
RMS_ALLOWED_ORIGIN = required_env("RMS_ALLOWED_ORIGIN")

RMS_MAX_SUBSCRIPTION_SECONDS = int(
  required_env("RMS_MAX_SUBSCRIPTION_SECONDS")
)

RMS_AVIATOR_INACTIVITY_SECONDS = 5 * 60

if len(RMS_JWT_SECRET.encode("utf-8")) < 32:
  raise RuntimeError("RMS JWT secret must be at least 32 bytes")

if RMS_MAX_SUBSCRIPTION_SECONDS <= 0:
  raise RuntimeError("Invalid RMS maximum subscription duration")

origin = urlsplit(RMS_ALLOWED_ORIGIN)

if (
  origin.scheme != "https"
  or not origin.hostname
  or origin.username is not None
  or origin.password is not None
  or RMS_ALLOWED_ORIGIN != f"https://{origin.netloc}"
):
  raise RuntimeError("Invalid RMS allowed origin")

RMS_MAX_CONCURRENT_SUBSCRIPTIONS = int(
  required_env("RMS_MAX_CONCURRENT_SUBSCRIPTIONS")
)

if RMS_MAX_CONCURRENT_SUBSCRIPTIONS <= 0:
  raise RuntimeError("Invalid RMS subscription capacity")
