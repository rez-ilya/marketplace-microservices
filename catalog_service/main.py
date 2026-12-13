from observability import install
import os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
import consul_registry
from psycopg import conninfo, sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

database = ConnectionPool(conninfo.make_conninfo(
    host="postgres", dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
), kwargs={"row_factory": dict_row}, min_size=1, max_size=8, open=False)


INSTANCE_ID = os.getenv("INSTANCE_NAME", "catalog-dev")
PORT = int(os.getenv("PORT", "8002"))

class ProductCreate(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    description: str = ""
    price: float = Field(gt=0)
    category: str = "general"
    quantity: int = Field(default=0, ge=0)


class ProductUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    description: str | None = None
    price: float | None = Field(default=None, gt=0)
    category: str | None = None
    quantity: int | None = Field(default=None, ge=0)


service = consul_registry.make_registration("catalog-service", PORT)


@asynccontextmanager
async def lifespan(app):
    database.open(wait=True)
    await consul_registry.register(service)
    try:
        yield
    finally:
        await consul_registry.deregister(service["ID"])
        database.close()


app = FastAPI(title="Catalog Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    with database.connection(timeout=2) as conn:
        conn.execute("SELECT 1")
    return {"status": "ok", "service": "catalog", "instance_id": INSTANCE_ID}


@app.get("/products")
def list_products(page: int = Query(1, ge=1), size: int = Query(10, ge=1, le=100), ids: str | None = None):
    with database.connection() as conn:
        if ids:
            try:
                id_list = [int(value) for value in ids.split(",")]
            except ValueError:
                raise HTTPException(400, "Параметр ids должен быть списком чисел через запятую")
            found = conn.execute("SELECT * FROM products WHERE id = ANY(%s)", (id_list,)).fetchall()
            by_id = {row["id"]: row for row in found}
            items = [by_id[product_id] for product_id in id_list if product_id in by_id]
            return {"instance_id": INSTANCE_ID, "page": 1, "size": len(items), "total": len(items), "products": items}

        total = conn.execute("SELECT count(*) AS total FROM products").fetchone()["total"]
        items = conn.execute("SELECT * FROM products ORDER BY id LIMIT %s OFFSET %s",
                             (size, (page - 1) * size)).fetchall()
    return {"instance_id": INSTANCE_ID, "page": page, "size": size, "total": total, "products": items}


def product_response(product):
    if product is None:
        raise HTTPException(404, "Товар не найден")
    return {"instance_id": INSTANCE_ID, "product": product}


@app.get("/products/{product_id}")
def get_product(product_id: int):
    with database.connection() as conn:
        return product_response(conn.execute("SELECT * FROM products WHERE id = %s", (product_id,)).fetchone())


@app.post("/products", status_code=201)
def create_product(data: ProductCreate):
    with database.connection() as conn:
        product = conn.execute(
            "INSERT INTO products (name, description, price, category, quantity) "
            "VALUES (%(name)s, %(description)s, %(price)s, %(category)s, %(quantity)s) RETURNING *",
            data.model_dump(),
        ).fetchone()
    return product_response(product)


@app.put("/products/{product_id}")
def update_product(product_id: int, data: ProductUpdate):
    changes = data.model_dump(exclude_unset=True, exclude_none=True)
    if not changes:
        return get_product(product_id)
    assignments = sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(field)) for field in changes)
    with database.connection() as conn:
        product = conn.execute(
            sql.SQL("UPDATE products SET {} WHERE id = %s RETURNING *").format(assignments),
            (*changes.values(), product_id),
        ).fetchone()
    return product_response(product)


@app.delete("/products/{product_id}", status_code=204)
def delete_product(product_id: int):
    with database.connection() as conn:
        if not conn.execute("DELETE FROM products WHERE id = %s", (product_id,)).rowcount:
            raise HTTPException(404, "Товар не найден")


install(app, INSTANCE_ID)
