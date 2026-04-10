import sys
import os

sys.path.insert(0, "/app")

from fastapi import FastAPI
from core.logging_config import configure_logging
from core.config import settings

app = FastAPI(title="Investment Assistant API")


@app.on_event("startup")
async def startup():
    configure_logging(settings.log_level)


@app.get("/")
async def root():
    return {"status": "ok"}


@app.get("/health")
async def health():
    return {"status": "ok"}
