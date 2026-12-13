# нарушение бизнес-правила: команду выполнить нельзя, новое событие не создаётся
class BusinessRuleError(Exception):
    pass


# агрегат заказа: состояние живёт только в памяти на время команды и строится из событий
class OrderAggregate:

    def __init__(self, order_id):
        self.id = order_id
        self.user_id = None
        self.status = None
        self.total_amount = 0
        self.items = []
        self.created_at = None
        self.version = 0

    # применение одного события к состоянию
    def apply(self, event):
        payload = event["payload"]
        if event["eventType"] == "OrderCreated":
            self.user_id = payload["userId"]
            self.items = payload["items"]
            self.total_amount = payload["totalAmount"]
            self.created_at = event["timestamp"]
            self.status = "CREATED"
        elif event["eventType"] == "OrderPaid":
            self.status = "CONFIRMED"
        elif event["eventType"] == "OrderCancelled":
            self.status = "CANCELLED"
        self.version = event["version"]

    # команда создания: проверка правил и данные нового события
    def create(self, user_id, items, total_amount):
        if self.status is not None:
            raise BusinessRuleError("Заказ уже существует")
        return "OrderCreated", {"userId": user_id, "items": items, "totalAmount": total_amount}

    # команда оплаты: проверка правил и данные нового события
    def pay(self, transaction_id):
        if self.status != "CREATED":
            raise BusinessRuleError("Оплата допустима только для необработанного заказа")
        return "OrderPaid", {"amount": self.total_amount, "transactionId": transaction_id}

    # команда отмены: проверка правил и данные нового события
    def cancel(self):
        if self.status == "CANCELLED":
            raise BusinessRuleError("Заказ уже отменён")
        return "OrderCancelled", {"reason": "Отменён пользователем"}


# rehydration: последовательный прогон событий восстанавливает текущее состояние заказа
def rehydrate(order_id, events):
    order = OrderAggregate(order_id)
    for event in events:
        order.apply(event)
    return order
