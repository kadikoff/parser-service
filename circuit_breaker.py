import enum
import functools
import threading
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
    sleep_time_sec: float,
    recovery_time_sec: float = 30,
):
    """Декоратор-фабрика, реализующий паттерн Circuit Breaker.

    Состояния выключателя:
    - CLOSED — штатный режим: вызовы выполняются, результаты пишутся в историю.
      После единичной сетевой ошибки следующий вызов выдерживает паузу
      sleep_time_sec. Если последние error_count вызовов подряд завершились
      сетевой ошибкой, выключатель переходит в OPEN.
    - OPEN — сервис считается недоступным: вызовы сразу завершаются
      NotAliveError без обращения к сервису. Через recovery_time_sec
      выключатель переходит в HALF_OPEN.
    - HALF_OPEN — пропускается один пробный вызов (остальные параллельные
      получают NotAliveError). Успех возвращает выключатель в CLOSED
      с очищенной историей, сетевая ошибка — снова в OPEN.

    Ошибки, не входящие в network_errors, пробрасываются как есть
    и не влияют на состояние выключателя.

    Args:
        state_count: Размер буфера истории вызовов (должен быть > 10).
        error_count: Порог ошибок подряд для размыкания (от 1 до 9).
        network_errors: Типы исключений, которые считаются сетевыми ошибками.
        sleep_time_sec: Пауза в секундах перед повторной попыткой после ошибки.
        recovery_time_sec: Время в секундах, через которое разомкнутый
            выключатель пропускает пробный вызов.

    Raises:
        ValueError: Если параметры не проходят валидацию.
    """
    if state_count <= 10:
        raise ValueError("state_count должен быть больше 10")
    if not 1 <= error_count < 10:
        raise ValueError("error_count должен быть от 1 до 9")
    if not network_errors:
        raise ValueError("network_errors не может быть пустым")
    if sleep_time_sec < 0:
        raise ValueError("sleep_time_sec не может быть отрицательным")
    if recovery_time_sec < 0:
        raise ValueError("recovery_time_sec не может быть отрицательным")

    network_errors_tuple = tuple(network_errors)

    def decorator(func):
        # Состояние привязано к конкретной декорируемой функции
        lock = threading.Lock()
        history = deque(maxlen=state_count)  # True — успех, False — сетевая ошибка
        status = BreakerState.CLOSED
        opened_at = 0.0
        trial_in_progress = False

        def _acquire_call():
            """Решает, можно ли выполнить вызов. Возвращает (пробный ли вызов, нужна ли пауза)."""
            nonlocal status, trial_in_progress
            with lock:
                if status is BreakerState.OPEN:
                    if time.monotonic() - opened_at < recovery_time_sec:
                        raise NotAliveError(
                            f"Сервис недоступен: последние {error_count} "
                            f"вызовов завершились ошибкой"
                        )
                    status = BreakerState.HALF_OPEN

                if status is BreakerState.HALF_OPEN:
                    if trial_in_progress:
                        raise NotAliveError(
                            "Сервис недоступен: выполняется пробный вызов"
                        )
                    trial_in_progress = True
                    return True, False

                return False, bool(history) and history[-1] is False

        def _record(is_trial, success):
            nonlocal status, opened_at, trial_in_progress
            with lock:
                if is_trial:
                    trial_in_progress = False
                    if success is None:
                        # Не сетевая ошибка: пробный вызов ничего не показал
                        return
                    if success:
                        status = BreakerState.CLOSED
                        history.clear()
                        history.append(True)
                    else:
                        status = BreakerState.OPEN
                        opened_at = time.monotonic()
                    return

                if success is None:
                    return
                history.append(success)
                if (
                    status is BreakerState.CLOSED
                    and len(history) >= error_count
                    and not any(list(history)[-error_count:])
                ):
                    status = BreakerState.OPEN
                    opened_at = time.monotonic()

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            is_trial, need_backoff = _acquire_call()
            if need_backoff:
                time.sleep(sleep_time_sec)

            try:
                result = func(*args, **kwargs)
            except network_errors_tuple:
                _record(is_trial, False)
                raise
            except BaseException:
                _record(is_trial, None)
                raise
            _record(is_trial, True)
            return result

        def get_state():
            """Текущее состояние выключателя (для мониторинга и тестов)."""
            with lock:
                return status

        wrapper.get_state = get_state
        return wrapper

    return decorator
