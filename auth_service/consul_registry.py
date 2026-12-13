import asyncio # # асинхронность, отсюда нужен asyncio.sleep — пауза, которая не блокирует программу
import os
import socket # сетевые функции: имя хоста и IP-адрес контейнера
import httpx # HTTP-клиент, через него наш код сам отправляет запросы (в Consul). Отличие: работает ассинхронно

CONSUL_URL = "http://" + os.getenv("CONSUL_HOST", "consul") + ":8500"


def make_registration(name, port):
    instance = os.getenv("INSTANCE_NAME", socket.gethostname())
    address = socket.gethostbyname(socket.gethostname())
    return {
        "Name": name,
        "ID": name + "-" + instance,
        "Address": address,
        "Port": port,
        "Check": { # Проверка здоровья сервиса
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
