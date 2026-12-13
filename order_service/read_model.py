# read-модель: готовые для чтения заказы, id заказа -> документ
read_model = {}


# обновление read-модели одним событием; устаревшие и повторные события пропускаются
def project(event):
    order = read_model.get(event["orderId"])
    payload = event["payload"]
    if event["eventType"] == "OrderCreated":
        if order is not None:
            return
        order = {
            "id": event["orderId"],
            "userId": payload["userId"],
            "status": "CREATED",
            "totalAmount": payload["totalAmount"],
            "items": payload["items"],
            "createdAt": event["timestamp"],
            "paidAt": None,
            "cancelledAt": None,
            "cancelReason": None,
        }
        read_model[event["orderId"]] = order
    elif order is None or event["version"] <= order["version"]:
        return
    elif event["eventType"] == "OrderPaid":
        order["status"] = "CONFIRMED"
        order["paidAt"] = event["timestamp"]
        order["transactionId"] = payload["transactionId"]
    elif event["eventType"] == "OrderCancelled":
        order["status"] = "CANCELLED"
        order["cancelledAt"] = event["timestamp"]
        order["cancelReason"] = payload["reason"]
    order["version"] = event["version"]
    order["updatedAt"] = event["timestamp"]


# запрос: один заказ или None
def find_order(order_id):
    return read_model.get(order_id)


# запрос: все заказы пользователя
def find_by_user(user_id):
    return [order for order in read_model.values() if order["userId"] == user_id]
