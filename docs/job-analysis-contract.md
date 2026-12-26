# Анализ завершённого Job

Анализ вызывается отдельно для своего бэктеста в состоянии `completed` или `failed`. Обычное чтение Job и чтение сохранённого анализа не вызывают Tool. Маршруты, схемы и коды ошибок описаны в [OpenAPI](api/openapi.yaml).

## Вход и выход Tool

На вход передаётся `{"state":"completed"}` либо `{"state":"failed"}`. Если остановилась загрузка рыночных данных с кодом `market_data_unavailable`, вход содержит ещё `"error_code":"market_data_unavailable"`. Идентификаторы, ключи, настройки, результаты и текст ошибки остаются в сервисе.

| Действие | Сценарий |
|---|---|
| `review_backtest_result` | Завершился бэктест, оператору предлагается сверить метрики и историю сделок |
| `check_market_data_source` | Бэктест завершился с `market_data_unavailable`, оператору предлагается проверить загрузку свечей |
| `inspect_job_failure` | Другой сбой, оператору предлагается проверить журнал задания |

Пример ответа от Tool.

```json
{
  "action": "check_market_data_source",
  "reason": "Данные для бэктеста недоступны. Проверьте источник свечей MOEX ISS.",
  "evidence": [{"field": "error_code", "value": "market_data_unavailable"}],
  "confidence": 0.8
}
```

[JobGateway](../src/tradelab/http/jobs.py) проверяет принадлежность Job. [Обработчик предложения](../src/tradelab/domain/job_analysis.py) проверяет состояние до вызова Tool, затем проверяет схему, диапазон уверенности и каждый факт. Совет должен ссылаться на факт из соответствующей строки таблицы. При `504 analysis_tool_timeout` или `502 invalid_analysis_proposal` можно повторить запрос. Исходный Job остаётся доступен.

## Сохранение и миграция

`POST /jobs/{job_id}/analysis` сохраняет первый валидный совет для этой попытки. `GET` по тому же пути возвращает `proposal` и `decision`. Оба поля равны `null`, если совета ещё нет. Команда `PUT /jobs/{job_id}/analysis/{proposal_id}/decision` принимает `{"choice":"accept","comment":"Сверю доступность ISS"}` или `choice: reject`. Сервис сохраняет исходный комментарий и серверное время. Точный повтор возвращает эти значения, новый выбор или другой комментарий даёт конфликт. Принятие не запускает Job и не вызывает ISS.

Миграции 007 и 008 создают таблицы предложений и решений в SQLite и PostgreSQL. [Проверка обновления](../tests/integration/test_http_api.py) поднимает базу со схемой до 007, сохраняет завершённый Job, читает его прежним запросом, применяет миграцию и сверяет исход Job после перезапуска.

```bash
uv run --locked pytest -q tests/integration/test_http_api.py -k analysis_survives_migration
```
