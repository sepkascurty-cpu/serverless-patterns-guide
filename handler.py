"""Idempotent SQS-triggered Lambda: order payment processor.

Plain-words version: SQS is a courier who would rather deliver twice than
lose a parcel. For payments, "delivered twice" must never mean "charged
twice" -- and "failed once" must never mean "silently dropped". Both
guarantees come from a small state machine in DynamoDB:

    (absent) --claim--> IN_PROGRESS --success--> COMPLETED
                           |
                           +--failure--> claim released, queue retries

Patterns demonstrated:
  1. Idempotency via DynamoDB conditional write (safe under at-least-once
     delivery), with the claim RELEASED on failure so the retry is not
     mistaken for a duplicate. Claiming without releasing is the classic
     bug: the first attempt fails, the retry is skipped, the order is lost.
  2. Partial batch responses so one poison message never nukes the batch.
  3. Malformed messages reported as batch failures (they redrive to the
     DLQ after maxReceiveCount) instead of raising, which would fail --
     and redeliver -- every good message in the batch too.

Deploy: zip this file, set env var TABLE_NAME, wire the Lambda to the SQS
queue with ReportBatchItemFailures enabled. Table key: order_id (string),
TTL attribute: ttl.
"""

import json
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
TABLE_NAME = os.environ.get("TABLE_NAME", "order-idempotency")
table = dynamodb.Table(TABLE_NAME)


def claim(order_id: str, ttl_hours: int = 24) -> bool:
    """Atomically claim order_id. True = we own it, False = already seen."""
    try:
        table.put_item(
            Item={
                "order_id": order_id,
                "status": "IN_PROGRESS",
                "claimed_at": int(time.time()),
                "ttl": int(time.time()) + ttl_hours * 3600,
            },
            ConditionExpression="attribute_not_exists(order_id)",
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.info("duplicate delivery skipped: %s", order_id)
            return False
        raise


def complete(order_id: str) -> None:
    """Mark the claim COMPLETED; later duplicates stay skipped forever
    (until TTL expiry, by which time the queue can no longer redeliver)."""
    table.update_item(
        Key={"order_id": order_id},
        UpdateExpression="SET #s = :done",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":done": "COMPLETED"},
    )


def release(order_id: str) -> None:
    """Forget an IN_PROGRESS claim after a transient failure, so the
    queue's retry is processed instead of skipped as a duplicate."""
    table.delete_item(
        Key={"order_id": order_id},
        ConditionExpression="#s = :wip",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":wip": "IN_PROGRESS"},
    )


def process_order(order: dict) -> None:
    """Business logic goes here: charge payment, emit order.paid, etc.

    Must itself be safe to call again after a partial failure (e.g. pass
    order_id as the payment provider's idempotency key) -- no local
    state machine can undo an external charge that already succeeded.
    """
    logger.info("processing order %s amount=%s",
                order["order_id"], order.get("amount"))
    # ... call payment provider with idempotency key = order_id ...


def lambda_handler(event, context):  # noqa: ANN001, ANN201 - Lambda signature
    """SQS entrypoint with partial batch responses."""
    batch_failures = []

    for record in event.get("Records", []):
        message_id = record.get("messageId", "unknown")
        try:
            order = json.loads(record["body"])
            order_id = order["order_id"]
        except (json.JSONDecodeError, KeyError):
            # Malformed payload will never parse. Report ONLY this message:
            # SQS redrives it to the DLQ after maxReceiveCount, while the
            # good siblings are deleted as processed. Raising here would
            # redeliver the whole batch instead.
            logger.error("unparseable message %s -> DLQ path", message_id)
            batch_failures.append({"itemIdentifier": message_id})
            continue

        if not claim(order_id):
            continue  # duplicate delivery, already handled

        try:
            process_order(order)
        except Exception:
            logger.exception("order failed, releasing claim: %s", order_id)
            release(order_id)
            batch_failures.append({"itemIdentifier": message_id})
        else:
            complete(order_id)

    return {"batchItemFailures": batch_failures}
