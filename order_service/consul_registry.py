import asyncio
import os
import random
import socket
import httpx

CONSUL_URL = "http://" + os.getenv("CONSUL_HOST", "consul") + ":8500"


def make_registration(name, port):
    instance = os.getenv("INSTANCE_NAME", socket.gethostname())
    address = socket.gethostbyname(socket.gethostname())
    return {
        "Name": name,
        "ID": name + "-" + instance,
        "Address": address,
        "Port": port,
        "Check": {
            "HTTP": f"http://{address}:{port}/health",
            "Interval": "10s",
            "Timeout": "3s",
            "DeregisterCriticalServiceAfter": "1m",
        },
    }


async def register(service):
    async with httpx.AsyncClient() as client:
        for attempt in range(10):
            try:
                r = await client.put(CONSUL_URL + "/v1/agent/service/register", json=service)
                r.raise_for_status()
                print("Зарегистрирован в Consul:", service["ID"], service["Address"], service["Port"])
                return
            except httpx.HTTPError as e:
                print("Не удалось зарегистрироваться в Consul, попытка", attempt + 1, e)
                await asyncio.sleep(2)
    print("Сервис работает без регистрации в Consul")


async def deregister(service_id):
    try:
        async with httpx.AsyncClient() as client:
            await client.put(CONSUL_URL + "/v1/agent/service/deregister/" + service_id)
        print("Удалён из Consul:", service_id)
    except httpx.HTTPError as e:
        print("Ошибка при удалении из Consul:", e)


# поиск адреса живого экземпляра сервиса через Consul
async def find_service(name):
    async with httpx.AsyncClient() as client:
        r = await client.get(CONSUL_URL + "/v1/health/service/" + name, params={"passing": "true"})
    instances = r.json()
    if not instances:
        raise Exception("Сервис " + name + " не найден в Consul")
    service = random.choice(instances)["Service"]
    return "http://" + service["Address"] + ":" + str(service["Port"])
