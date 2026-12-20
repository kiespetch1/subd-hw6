# Переводы между счетами на Kafka Streams

Сервис отбрасывает повторные переводы, записывает проводки и пересчитывает баланс после каждой проводки.

- [Отчёт, воспроизведение и анализ сбоев](REPORT.md)
- [Код приложения](streams-app/src/main/java/ru/cu/TransferStreamsApp.java) и [тест топологии](streams-app/src/test/java/ru/cu/TransferStreamsAppTest.java)
- [Топология](results/topology.txt) и результаты опытов [exactly-once](results/eos/check.txt) и [at-least-once](results/alos/check.txt)
- [Исходное задание](TASK.md)

Для повторной проверки сохранённых результатов достаточно запустить из корня проекта `sh check.sh eos --offline` и `sh check.sh alos --offline`. Код возврата 1 означает, что хотя бы одно условие C1–C4 нарушено.
