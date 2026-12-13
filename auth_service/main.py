from observability import install
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from passlib.context import CryptContext
from pydantic import BaseModel, EmailStr, Field

import consul_registry

SECRET_KEY = os.getenv("AUTH_SECRET", "lab-secret-key")
ALGORITHM = "HS256"
TOKEN_MINUTES = 30
PORT = int(os.getenv("PORT", "8001"))

users = {}

pwd_context = CryptContext(schemes=["pbkdf2_sha256"])


class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=6, max_length=72)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class UserResponse(BaseModel):
    id: str
    email: str
    role: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str


def create_token(user):
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user["id"]),
        "email": user["email"],
        "role": user["role"],
        "iat": now,
        "exp": now + timedelta(minutes=TOKEN_MINUTES),
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


bearer = HTTPBearer()


def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    try:
        payload = jwt.decode(credentials.credentials, SECRET_KEY, algorithms=[ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(401, "Токен истёк")
    except jwt.PyJWTError:
        raise HTTPException(401, "Недействительный токен")

    user = users.get(payload["email"])
    if user is None:
        raise HTTPException(401, "Пользователь не найден")
    return user


service = consul_registry.make_registration("auth-service", PORT)


@asynccontextmanager
async def lifespan(app):
    admin_email = os.getenv("ADMIN_EMAIL")
    admin_password = os.getenv("ADMIN_PASSWORD")
    if admin_email and admin_password:
        users[admin_email] = {
            "id": str(uuid.uuid4()), "email": admin_email, "role": "admin",
            "password_hash": pwd_context.hash(admin_password),
        }
    await consul_registry.register(service)
    yield
    await consul_registry.deregister(service["ID"])


app = FastAPI(title="Auth Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "service": "auth"}


@app.post("/register", status_code=201, response_model=UserResponse)
def register(data: RegisterRequest):
    if data.email in users:
        raise HTTPException(409, "Пользователь с таким email уже существует")

    user = {
        "id": str(uuid.uuid4()),
        "role": "customer",
        "email": data.email,
        "password_hash": pwd_context.hash(data.password),
    }
    saved = users.setdefault(data.email, user) # race condition
    if saved is not user:
        raise HTTPException(409, "Пользователь с таким email уже существует")
    return user


@app.post("/login", response_model=TokenResponse)
def login(data: LoginRequest):
    user = users.get(data.email)
    if user is None or not pwd_context.verify(data.password, user["password_hash"]):
        raise HTTPException(401, "Неверный email или пароль")

    return {"access_token": create_token(user), "token_type": "bearer"}


@app.get("/me", response_model=UserResponse)
def me(user=Depends(get_current_user)):
    return user


install(app, "auth")
