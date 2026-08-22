from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    model: str
    model_loaded: bool
    dimension: int
