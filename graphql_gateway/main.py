import os
import random

import httpx
from aiodataloader import DataLoader
from graphql import GraphQLError
from ariadne import ObjectType, QueryType, load_schema_from_path, make_executable_schema
from ariadne.asgi import GraphQL
from ariadne.explorer import ExplorerPlayground

CONSUL_URL = "http://" + os.getenv("CONSUL_HOST", "consul") + ":8500"
DEV_MODE = os.getenv("APP_ENV", "dev") == "dev"


async def find_service(name):
    async with httpx.AsyncClient() as client:
        r = await client.get(CONSUL_URL + "/v1/health/service/" + name, params={"passing": "true"})
    instances = r.json()
    # Пример ответа: [{"Node": {"Node": "auth-service-1", "Address": "172.18.0.5"}, "Service": {"Service": "auth-service", "Address": "172.18.0.5", "Port": 8001}, "Checks": [...]}, ...]
    if not instances:
        raise Exception("Сервис " + name + " не найден в Consul")
    service = random.choice(instances)["Service"]
    return "http://" + service["Address"] + ":" + str(service["Port"])


async def load_products(product_ids):
    catalog_url = await find_service("catalog-service")
    ids = ",".join(str(i) for i in product_ids)
    print("DataLoader: запрос в Catalog", catalog_url, "ids =", ids)

    async with httpx.AsyncClient() as client:
        r = await client.get(catalog_url + "/products", params={"ids": ids})
    r.raise_for_status()

    found = {}
    for product in r.json()["products"]:
        found[product["id"]] = product
    # результат должен быть в том же порядке, что и product_ids
    return [found.get(product_id) for product_id in product_ids]


query = QueryType()
order_item = ObjectType("OrderItem")


@query.field("ordersByUserId")
async def resolve_orders_by_user_id(_, info, userId):
    authenticated_id = info.context["request"].headers.get("X-User-Id")
    if userId != authenticated_id:
        raise GraphQLError("Доступны только свои заказы")
    order_url = await find_service("order-service")
    print("Запрос в Order Service", order_url, "userId =", userId)

    async with httpx.AsyncClient() as client:
        r = await client.get(order_url + "/orders", headers={"X-User-Id": authenticated_id})
    r.raise_for_status()
    return r.json()


@order_item.field("product")
async def resolve_product(item, info):
    loader = info.context["product_loader"]
    return await loader.load(item["productId"])


def get_context(request, data):
    # новый DataLoader на каждый запрос, чтобы кэш не жил между запросами
    return {"request": request, "product_loader": DataLoader(load_products)}


type_defs = load_schema_from_path("schema.graphql")
schema = make_executable_schema(type_defs, query, order_item)

app = GraphQL(
    schema,
    context_value=get_context,
    introspection=DEV_MODE,
    debug=DEV_MODE,
    explorer=ExplorerPlayground(title="Marketplace GraphQL"),
)
