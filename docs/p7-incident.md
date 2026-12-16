# Разбор отказа MOEX ISS

Сценарий запускает локальный HTTP API, worker отдельным процессом и управляемый HTTP fake. Fake отвечает
HTTP 503 на загрузку свечей. Тест задаёт максимум две попытки и проверяет, что оба GET запрашивают одну
страницу. Затем он читает сохранённое состояние Job через API.

```bash
uv run pytest -q -s tests/integration/test_p7_incident.py
```

Безопасный фрагмент тестового прогона. Для компактности оставлены поля, по которым связываются события.

```json
{"event":"http.request","operation":"job.create","correlation_id":"259d67f3-449b-482a-89fc-52d88e2fb2fd","job_id":"f888c9b1-9801-458e-a268-f21abfd4fd1b","status":202}
{"event":"job.started","operation":"backtest","correlation_id":"259d67f3-449b-482a-89fc-52d88e2fb2fd","job_id":"f888c9b1-9801-458e-a268-f21abfd4fd1b","outcome":"running"}
{"event":"job.finished","operation":"backtest","correlation_id":"259d67f3-449b-482a-89fc-52d88e2fb2fd","job_id":"f888c9b1-9801-458e-a268-f21abfd4fd1b","outcome":"failed","error_code":"market_data_unavailable"}
{"event":"http.request","operation":"job.read","correlation_id":"0d7039b8-28c5-4838-b9e8-3452d5ea3898","job_id":"f888c9b1-9801-458e-a268-f21abfd4fd1b","status":200}
```

**Факты по журналу.** API принял бэктест и вернул 202. Worker начал выполнение той же Job и завершил его
с `market_data_unavailable`. Запрос состояния получил отдельный correlation ID. HTTP 200 относится к чтению
состояния. Тест подтвердил, что сохранённая Job имеет статус `failed` и снимок отсутствует.

**Гипотезы и проверка.** Код `market_data_unavailable` также возможен при сетевой ошибке или истечении бюджета.
Только по этим событиям причину и число попыток установить нельзя. В воспроизведении причину
и число запросов подтверждают настройки и журнал запросов fake. Для расследования такого же отказа в рабочей среде
потребуются безопасные метаданные попыток адаптера, например HTTP-статус, длительность и смещение страницы,
а для проверки состояния поставщика — диагностика поставщика за тот же интервал.
