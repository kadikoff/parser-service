import threading
import unittest
from unittest import mock

from circuit_breaker import BreakerState, NotAliveError, circuit_breaker


class FakeClock:
    """Подменяет time.monotonic и time.sleep, чтобы тесты не ждали реально."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class CircuitBreakerTestCase(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        patcher = mock.patch.multiple(
            "circuit_breaker.time",
            monotonic=self.clock.monotonic,
            sleep=self.clock.sleep,
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def make_service(self, **overrides):
        """Возвращает задекорированную функцию, поведением которой управляет self.outcome."""
        params = dict(
            state_count=15,
            error_count=3,
            network_errors=[ConnectionError, TimeoutError],
            sleep_time_sec=5,
            recovery_time_sec=60,
        )
        params.update(overrides)
        self.outcome = "ok"
        self.calls = 0

        @circuit_breaker(**params)
        def service():
            self.calls += 1
            if isinstance(self.outcome, BaseException):
                raise self.outcome
            return self.outcome

        return service

    def fail_times(self, service, n, exc=ConnectionError):
        self.outcome = exc()
        for _ in range(n):
            with self.assertRaises(exc):
                service()


class ValidationTests(CircuitBreakerTestCase):
    def test_invalid_params(self):
        base = dict(
            state_count=15,
            error_count=3,
            network_errors=[ConnectionError],
            sleep_time_sec=1,
        )
        cases = [
            {"state_count": 10},
            {"error_count": 10},
            {"error_count": 0},
            {"network_errors": []},
            {"sleep_time_sec": -1},
            {"recovery_time_sec": -1},
        ]
        for override in cases:
            with self.subTest(override=override):
                with self.assertRaises(ValueError):
                    circuit_breaker(**{**base, **override})


class ClosedStateTests(CircuitBreakerTestCase):
    def test_success_returns_result_and_keeps_closed(self):
        service = self.make_service()
        self.assertEqual(service(), "ok")
        self.assertIs(service.get_state(), BreakerState.CLOSED)
        self.assertEqual(self.clock.sleeps, [])

    def test_backoff_after_single_network_error(self):
        service = self.make_service()
        self.fail_times(service, 1)
        self.outcome = "ok"
        self.assertEqual(service(), "ok")
        self.assertEqual(self.clock.sleeps, [5])

    def test_non_network_error_passes_through_and_is_not_recorded(self):
        service = self.make_service()
        self.fail_times(service, 5, exc=ValueError)
        self.assertIs(service.get_state(), BreakerState.CLOSED)
        self.assertEqual(self.clock.sleeps, [])

    def test_non_consecutive_errors_do_not_open(self):
        service = self.make_service()
        for _ in range(3):
            self.fail_times(service, 2)
            self.outcome = "ok"
            service()
        self.assertIs(service.get_state(), BreakerState.CLOSED)

    def test_preserves_function_metadata(self):
        @circuit_breaker(15, 3, [ConnectionError], 0)
        def fetch():
            """Doc."""

        self.assertEqual(fetch.__name__, "fetch")
        self.assertEqual(fetch.__doc__, "Doc.")


class OpenStateTests(CircuitBreakerTestCase):
    def test_opens_after_error_count_consecutive_errors(self):
        service = self.make_service()
        self.fail_times(service, 3)
        self.assertIs(service.get_state(), BreakerState.OPEN)

        calls_before = self.calls
        with self.assertRaises(NotAliveError):
            service()
        self.assertEqual(self.calls, calls_before)

    def test_half_open_after_recovery_time_and_closes_on_success(self):
        service = self.make_service()
        self.fail_times(service, 3)
        self.clock.now += 60

        self.outcome = "ok"
        self.assertEqual(service(), "ok")
        self.assertIs(service.get_state(), BreakerState.CLOSED)

        # История очищена: одна новая ошибка не размыкает цепь
        self.fail_times(service, 1)
        self.assertIs(service.get_state(), BreakerState.CLOSED)

    def test_failed_trial_reopens_for_another_recovery_period(self):
        service = self.make_service()
        self.fail_times(service, 3)
        self.clock.now += 60

        self.fail_times(service, 1)
        self.assertIs(service.get_state(), BreakerState.OPEN)

        self.clock.now += 59
        with self.assertRaises(NotAliveError):
            service()

        self.clock.now += 1
        self.outcome = "ok"
        self.assertEqual(service(), "ok")
        self.assertIs(service.get_state(), BreakerState.CLOSED)

    def test_trial_with_non_network_error_allows_next_trial(self):
        service = self.make_service()
        self.fail_times(service, 3)
        self.clock.now += 60

        self.fail_times(service, 1, exc=ValueError)
        self.assertIs(service.get_state(), BreakerState.HALF_OPEN)

        self.outcome = "ok"
        self.assertEqual(service(), "ok")
        self.assertIs(service.get_state(), BreakerState.CLOSED)

    def test_only_one_trial_call_at_a_time(self):
        started = threading.Event()
        release = threading.Event()
        fail = True

        @circuit_breaker(15, 3, [ConnectionError], 0, recovery_time_sec=60)
        def service():
            if fail:
                raise ConnectionError
            started.set()
            release.wait(timeout=5)
            return "ok"

        for _ in range(3):
            with self.assertRaises(ConnectionError):
                service()
        fail = False
        self.clock.now += 60

        results = []
        trial = threading.Thread(target=lambda: results.append(service()))
        trial.start()
        self.assertTrue(started.wait(timeout=5))

        with self.assertRaises(NotAliveError):
            service()

        release.set()
        trial.join(timeout=5)
        self.assertEqual(results, ["ok"])
        self.assertIs(service.get_state(), BreakerState.CLOSED)


if __name__ == "__main__":
    unittest.main()
