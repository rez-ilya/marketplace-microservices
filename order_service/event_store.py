import uuid
from datetime import datetime


# ошибка конкурентности: пока команда работала, в заказ уже записали другое событие
class ConcurrencyError(Exception):
    pass


# хранилище событий в памяти: события только дописываются, не меняются и не удаляются
class EventStore:

    def __init__(self):
        self.events_by_order = {}

    # все события одного заказа в порядке записи
    def load(self, order_id):
        return list(self.events_by_order.get(order_id, ()))

    # добавление события, если версия заказа не изменилась с момента загрузки
    def append(self, order_id, event_type, payload, expected_version):
        current_version = len(self.load(order_id))
        if current_version != expected_version:
            raise ConcurrencyError("Ожидалась версия " + str(expected_version) + ", текущая " + str(current_version))
        event = {
            "eventId": str(uuid.uuid4()),
            "orderId": order_id,
            "eventType": event_type,
            "payload": payload,
            "timestamp": datetime.now().isoformat(timespec="milliseconds"),
            "version": expected_version + 1,
        }
        self.events_by_order.setdefault(order_id, []).append(event)
        return event
