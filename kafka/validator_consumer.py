# validator_consumer.py
import json
import logging
import os

from confluent_kafka import Consumer, Producer

BOOTSTRAP = os.getenv("KAFKA_BROKER", "localhost:9092")
INPUT_TOPIC = "ashpaz.order"
VALID_TOPIC = "ashpaz.valid"
ERROR_TOPIC = "ashpaz.error_log"
GROUP_ID = "ashpaz-validator-group"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def validate_phone(order):
    phone = str(order.get("phone_number", "")).strip()
    if phone.startswith("+91") or phone.startswith("080"):
        return None
    return "INVALID_PHONE"


def validate_order_mode(order):
    if bool(order.get("request_online")) and bool(order.get("request_table")):
        return "ORDER_MODE_CONFLICT"
    return None


def validate_price(order):
    items = order.get("items", [])
    calculated = 0.0

    for item in items:
        unit_price = float(item.get("unit_price", 0))
        quantity = int(item.get("quantity", 0))
        calculated += unit_price * quantity

    expected = float(order.get("order_price", 0))

    if round(calculated, 2) != round(expected, 2):
        return "PRICE_MISMATCH"
    return None


def validate_order(order):
    errors = []

    for validator in (validate_phone, validate_order_mode, validate_price):
        err = validator(order)
        if err:
            errors.append(err)

    return errors


def build_error_payload(order, errors):
    error_type = errors[0] if len(errors) == 1 else "MULTI"
    return {
        "order_id": order.get("order_id"),
        "error_type": error_type,
        "error_reason": errors,
        "original_order": order
    }


def main():
    """
    BOOTSTRAP = os.getenv("KAFKA_BROKER", "localhost:9092")
    INPUT_TOPIC = "ashpaz.order"
    VALID_TOPIC = "ashpaz.valid"
    ERROR_TOPIC = "ashpaz.error_log"
    GROUP_ID = "ashpaz-validator-group"
    """
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })
    
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP
    })

    consumer.subscribe([INPUT_TOPIC])
    logging.info("Consumer started. Waiting for messages...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                logging.error("Kafka error: %s", msg.error())
                continue

            raw_value = msg.value().decode("utf-8")
            order = json.loads(raw_value)

            errors = validate_order(order)

            if not errors:
                producer.produce(
                    VALID_TOPIC,
                    value=json.dumps(order).encode("utf-8")
                )
                producer.flush()
                consumer.commit(msg)
                print(f"[VALID] order_id={order.get('order_id')}")
            else:
                error_payload = build_error_payload(order, errors)
                producer.produce(
                    ERROR_TOPIC,
                    value=json.dumps(error_payload).encode("utf-8")
                )
                producer.flush()
                consumer.commit(msg)
                print(f"[ERROR] order_id={order.get('order_id')} -> {errors}")

    except KeyboardInterrupt:
        logging.info("Stopping consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()