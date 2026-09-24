"""Пример использования Circuit Breaker для парсинга статей с Хабра."""

import urllib.request
import urllib.error

from circuit_breaker import circuit_breaker, NotAliveError


@circuit_breaker(
    state_count=15,
    error_count=3,
    network_errors=[
        urllib.error.URLError,
        ConnectionError,
        TimeoutError,
    ],
    sleep_time_sec=5,
    recovery_time_sec=60,
)
def fetch_habr_article(article_id: int) -> str:
    """Загружает HTML-страницу статьи с Хабра."""
    url = f"https://habr.com/ru/articles/{article_id}/"
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "ParserService/1.0"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read().decode("utf-8")


def main():
    article_ids = [869000, 869002, 869004]

    for article_id in article_ids:
        try:
            html = fetch_habr_article(article_id)
            print(f"Статья {article_id}: загружено {len(html)} символов")
        except NotAliveError as e:
            # Сервис недоступен — цепь разомкнута, запрос даже не отправлялся
            print(f"Статья {article_id}: сервис заблокирован — {e}")
            break
        except urllib.error.URLError as e:
            # Сетевая ошибка — записана в историю, но вызов пробросил исключение
            print(f"Статья {article_id}: ошибка сети — {e}")


if __name__ == "__main__":
    main()
