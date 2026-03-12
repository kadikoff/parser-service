import enum
import functools
import time
from collections import deque


class NotAliveError(Exception):
    """Исключение, выбрасываемое когда сервис недоступен (цепь разомкнута)."""


class BreakerState(enum.Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half-open"


def circuit_breaker(
    state_count: int,
    error_count: int,
    network_errors: list[type[Exception]],
    sleep_time_sec: int,
):
    """Декоратор-фабрика, реализующий паттерн Circuit Breaker.

    Оборачивает функцию, добавляя защиту от каскадных сбоев:
    - ведёт скользящую историю вызовов (успех/ошибка);
    - при накоплении error_count ошибок подряд блокирует вызовы (NotAliveError);
    - после единичной ошибки выдерживает паузу перед следующей попыткой.

    Args:
        state_count: Размер буфера истории состояний (должен быть > 10).
        error_count: Порог ошибок подряд для блокировки (должен быть < 10).
        network_errors: Типы исключений, которые считаются сетевыми ошибками.
        sleep_time_sec: Пауза в секундах перед повторной попыткой после ошибки.

    Raises:
        ValueError: Если параметры не проходят валидацию.
    """
    if state_count <= 10:
        raise ValueError("state_count должен быть больше 10")
    if error_count >= 10:
        raise ValueError("error_count должен быть меньше 10")
    if error_count > state_count:
        raise ValueError(
            "error_count не может превышать state_count"
        )
    if sleep_time_sec < 0:
        raise ValueError("sleep_time_sec не может быть отрицательным")

    def decorator(func):
        # Кортеж сетевых ошибок (создаётся один раз, а не при каждом вызове)
        network_errors_tuple = tuple(network_errors)

        # Состояние Circuit Breaker в замыкании (привязано к конкретной функции)
        state = {
            "status": BreakerState.CLOSED,
            "history": deque(maxlen=state_count),  # буфер истории (True=успех, False=ошибка)
            "last_failure_time": None,  # время последней ошибки
        }

        def _is_service_down():
            """Проверяет, являются ли последние error_count записей ошибками."""
            history = state["history"]
            if len(history) < error_count:
                return False
            return all(
                not result
                for result in list(history)[-error_count:]
            )

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            if _is_service_down():
                raise NotAliveError(
                    f"Сервис недоступен: последние {error_count} "
                    f"вызовов завершились ошибкой"
                )

            if state["history"] and state["history"][-1] is False:
                time.sleep(sleep_time_sec)

            try:
                result = func(*args, **kwargs)
            except network_errors_tuple:
                state["history"].append(False)
                state["last_failure_time"] = time.time()
                raise
            except Exception:
                raise
            else:
                state["history"].append(True)
                return result

        return wrapper

    return decorator
