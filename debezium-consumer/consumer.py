"""
Простой консьюмер для топиков Debezium CDC (Практическая работа 5, задание 1, п.5).

Подключается к топикам shop.public.users и shop.public.orders, которые
наполняет Debezium PostgreSQL connector, и печатает поступающие события
изменений (insert/update/delete) в терминал.

Запуск:
    pip install -r requirements.txt
    python consumer.py --bootstrap-servers localhost:19092
"""
import argparse
import json

from confluent_kafka import Consumer

DEFAULT_TOPICS = ["shop.public.users", "shop.public.orders"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Печатает CDC-события Debezium из Kafka в терминал")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:19092",
        help="адрес брокера(ов) Kafka, доступных снаружи Docker (по умолчанию localhost:19092)",
    )
    parser.add_argument(
        "--topics",
        nargs="+",
        default=DEFAULT_TOPICS,
        help=f"список топиков для чтения (по умолчанию {DEFAULT_TOPICS})",
    )
    parser.add_argument(
        "--group-id",
        default="debezium-cdc-printer",
        help="идентификатор группы консьюмеров",
    )
    return parser.parse_args()


def decode(raw: bytes | None):
    if raw is None:
        return None
    text = raw.decode("utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def main() -> None:
    args = parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_servers,
        "group.id": args.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe(args.topics)

    print(f"Слушаю топики {args.topics} на {args.bootstrap_servers} ...")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Ошибка консьюмера: {msg.error()}")
                continue

            key = decode(msg.key())
            value = decode(msg.value())
            operation = value.get("__op", "r") if isinstance(value, dict) else "?"
            print(
                f"[{msg.topic()}] partition={msg.partition()} offset={msg.offset()} "
                f"key={key} op={operation}\n    value={value}"
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
