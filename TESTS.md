# Офлайн-проверки

Python 3.13.17 на macOS. Оба прогона прошли, pip check не обнаружил конфликтов. Реальные библиотеки использованы с имитацией внешних сервисов. Проверка PNG выполнялась во втором прогоне.

|Тест|Заглушки|Установленные библиотеки|
|---|---|---|
|test_account_pages|OK|OK|
|test_be_failed|OK|OK|
|test_be_verified|OK|OK|
|test_budget|OK|OK|
|test_cancel_uncertain|OK|OK|
|test_concurrent|OK|OK|
|test_corruption|OK|OK|
|test_kill|OK|OK|
|test_live|OK|OK|
|test_live_session|OK|OK|
|test_old_button|OK|OK|
|test_order_contract|OK|OK|
|test_partial|OK|OK|
|test_reconnect|OK|OK|
|test_report|OK|OK|
|test_rollover|OK|OK|
|test_settle|OK|OK|
|test_shutdown_and_restore|OK|OK|
|test_sides|OK|OK|
|test_signal_to_card|OK|OK|
|test_skip_during_setup|OK|OK|
|test_stale|OK|OK|
|test_storage|OK|OK|
|test_unknown_order|OK|OK|
|test_unknown_position|OK|OK|
|test_unknown_restart|OK|OK|
|test_ws_subscription|OK|OK|

Публичная проверка соединения не прошла. Приватное API и Telegram по сети не проверялись.
