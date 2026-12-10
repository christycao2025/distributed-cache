async def test_crud_roundtrip(client):
    r = await client.get("/items/123")
    assert r.status_code == 404

    r = await client.put("/items/123", json={"name": "Example Item", "value": "example"})
    assert r.status_code == 200
    assert r.json() == {"id": "123", "name": "Example Item", "value": "example"}

    r = await client.get("/items/123")
    assert r.status_code == 200
    assert r.json()["name"] == "Example Item"

    r = await client.delete("/items/123")
    assert r.status_code == 204

    assert (await client.get("/items/123")).status_code == 404
    assert (await client.delete("/items/123")).status_code == 404


async def test_rejects_invalid_payload_and_id(client):
    assert (await client.put("/items/1", json={"name": ""})).status_code == 422
    assert (await client.get("/items/bad:id")).status_code == 422


async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "healthy"
    assert body["instance"] == "test-1"
    assert body["dependencies"] == {"redis": "healthy", "database": "healthy"}
    assert set(body["l1"]) == {"size", "hits", "misses", "evictions"}
