import asyncio

from fastapi import BackgroundTasks

from app import ingestion_gateway


def test_batch_ingest_publishes_each_matching_event(monkeypatch):
    class Producer:
        def __init__(self):
            self.published = []

        def is_connected(self):
            return True

        def publish_transaction(self, event):
            self.published.append(event)

    producer = Producer()
    monkeypatch.setattr(
        ingestion_gateway, "get_kafka_producer", lambda: producer
    )
    transactions = [
        ingestion_gateway.TransactionRequest(
            user_id="user-1",
            card_number="1234",
            amount=10,
            merchant="Merchant A",
            merchant_category="5411",
            ip_address="192.0.2.1",
            device_id="device-1",
            location="Location A",
        ),
        ingestion_gateway.TransactionRequest(
            user_id="user-2",
            card_number="5678",
            amount=20,
            merchant="Merchant B",
            merchant_category="5812",
            ip_address="192.0.2.2",
            device_id="device-2",
            location="Location B",
        ),
    ]
    background_tasks = BackgroundTasks()

    result = asyncio.run(
        ingestion_gateway.batch_ingest_transactions(transactions, background_tasks)
    )
    asyncio.run(background_tasks())

    assert result["batch_size"] == 2
    assert [event.transaction_id for event in producer.published] == result[
        "transaction_ids"
    ]
    assert [event.amount for event in producer.published] == [10, 20]
    assert [event.merchant for event in producer.published] == [
        "Merchant A",
        "Merchant B",
    ]
