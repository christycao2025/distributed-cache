from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response, status
from fastapi.responses import JSONResponse

from app.models import ITEM_ID_PATTERN, Item, ItemIn
from app.service import ItemService

router = APIRouter()

ItemId = Annotated[str, Path(pattern=ITEM_ID_PATTERN)]


def get_service(request: Request) -> ItemService:
    return request.app.state.service


Service = Annotated[ItemService, Depends(get_service)]


@router.get("/items/{item_id}", response_model=Item)
async def get_item(item_id: ItemId, service: Service) -> Item:
    item = await service.get_item(item_id)
    if item is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Item not found")
    return item


@router.put("/items/{item_id}", response_model=Item)
async def put_item(item_id: ItemId, body: ItemIn, service: Service) -> Item:
    return await service.put_item(item_id, body)


@router.delete("/items/{item_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_item(item_id: ItemId, service: Service) -> Response:
    if not await service.delete_item(item_id):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Item not found")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/health")
async def health(request: Request, service: Service) -> JSONResponse:
    deps = await service.health()
    if deps["database"] != "healthy":
        overall, code = "unhealthy", status.HTTP_503_SERVICE_UNAVAILABLE
    elif deps["redis"] != "healthy":
        # Still serving via DB fallback — degraded, not down.
        overall, code = "degraded", status.HTTP_200_OK
    else:
        overall, code = "healthy", status.HTTP_200_OK
    subscriber = getattr(request.app.state, "subscriber", None)
    body = {
        "status": overall,
        "instance": service.instance_id,
        "dependencies": deps,
        "invalidation_subscriber": "connected" if subscriber and subscriber.connected else "disconnected",
        "l1": service.l1_stats(),
    }
    return JSONResponse(body, status_code=code)
