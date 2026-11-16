import json
import os
from pathlib import Path
import time
from decimal import Decimal
from confluent_kafka import Producer
topic = "fx.quotes"
producer = Producer({
    "bootstrap.servers": os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"),
    "client.id": "fx-quote-simulator",
    "enable.idempotence": True,
    "acks": "all",
    "message.timeout.ms": 10000
})
delivery_errors = []
def delivery_report(error, kafka_message):
    if error is not None:
        delivery_errors.append(str(error))
        print("Delivery failed:", error)
    else:
        instrument = kafka_message.key().decode("utf-8")
        print(
            f"Delivered to {kafka_message.topic()}: "
            f"{instrument}"
        )
config_path = Path(__file__).parent / "Config.json"
with open(config_path, "r") as f:
    config = json.load(f)
pairs = config.get("currency_pairs", {})
providers = config.get("providers", [])
refresh_interval = config.get("update_interval_ms",1000 )
No_of_quotes = int(
    os.getenv(
        "FX_QUOTE_ROUNDS",
        config.get("Number_of_quotes", 10)
    )
)
print("Pairs:", pairs)
print("Providers:", providers)
print("Refresh Interval:", refresh_interval)
for counter in range(No_of_quotes):
 for pair_name, details in pairs.items():
    print("Pairs:", pair_name, "Reference Mid:", details["reference_mid"])
    mid_price = Decimal(details["reference_mid"]) + counter*pow(Decimal('1.01'), -5)  # Simulate price change
    for provider in providers:
        quote = {
            "pair": pair_name,
            "provider": provider,
            "mid_price": str(mid_price),
            "timestamp": time.time()
        }
        print("Quote:", quote)
        message = json.dumps(quote)
        producer.produce(
           topic=topic,
           key=pair_name.encode("utf-8"),
           value=message,
           on_delivery=delivery_report
        )    
        producer.poll(0)
        if delivery_errors:
           raise RuntimeError(delivery_errors[0])
remaining = producer.flush(30)

if remaining:
    raise RuntimeError(
        f"{remaining} messages were not delivered before timeout"
    )

if delivery_errors:
    raise RuntimeError(delivery_errors[0])

print("Producer finished successfully")
        
        





