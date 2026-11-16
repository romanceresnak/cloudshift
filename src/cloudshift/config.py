"""Environment configuration and AWS clients, created once per Lambda container."""
import os
import boto3

CONTROL_TABLE = os.environ.get("CONTROL_TABLE", "cloudshift-control")
OPERATIONS_TABLE = os.environ.get("OPERATIONS_TABLE", "cloudshift-operations")
BLUE_TABLE = os.environ.get("BLUE_TABLE", "cloudshift-orders-v1")
GREEN_TABLE = os.environ.get("GREEN_TABLE", "cloudshift-orders-v2")
ORDERS_QUEUE_URL = os.environ.get("ORDERS_QUEUE_URL", "")
SYNC_DLQ_URL = os.environ.get("SYNC_DLQ_URL", "")
REPORTS_BUCKET = os.environ.get("REPORTS_BUCKET", "")
STATE_MACHINE_ARN = os.environ.get("STATE_MACHINE_ARN", "")

_clients = {}


def ddb():
    """DynamoDB resource. Its client accepts native Python types, including in transactions."""
    if "ddb" not in _clients:
        _clients["ddb"] = boto3.resource("dynamodb")
    return _clients["ddb"]


def client(name):
    if name not in _clients:
        _clients[name] = boto3.client(name)
    return _clients[name]


def table(name):
    return ddb().Table(name)


def reset_clients():
    """Used by tests, which create fresh mocked AWS services per test."""
    _clients.clear()
