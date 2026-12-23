import os
from pathlib import Path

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
