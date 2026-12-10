from pydantic import BaseModel, Field

# Item ids become part of cache keys, so restrict them to a safe, colon-free alphabet.
ITEM_ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"


class ItemIn(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    value: str = Field(max_length=10_000)


class Item(BaseModel):
    id: str
    name: str
    value: str
