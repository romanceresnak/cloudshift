import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))

os.environ.update(
    AWS_DEFAULT_REGION="eu-west-1", AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing",
    CONTROL_TABLE="t-control", OPERATIONS_TABLE="t-ops", BLUE_TABLE="t-blue", GREEN_TABLE="t-green",
    REPORTS_BUCKET="t-reports", STATE_MACHINE_ARN="", DEMO_KEY="test-demo-key-123",
)
for var in ("AWS_CA_BUNDLE", "HTTPS_PROXY", "https_proxy", "AWS_PROFILE"):
    os.environ.pop(var, None)

import boto3  # noqa: E402
import pytest  # noqa: E402
from moto import mock_aws  # noqa: E402


@pytest.fixture
def aws():
    with mock_aws():
        from cloudshift import config, control
        config.reset_clients()
        control._cache.update(at=0.0, item=None)
        ddb = boto3.resource("dynamodb")

        def table(name, keys, stream=False):
            kwargs = dict(
                TableName=name, BillingMode="PAY_PER_REQUEST",
                KeySchema=[{"AttributeName": k, "KeyType": t} for k, t in keys],
                AttributeDefinitions=[{"AttributeName": k, "AttributeType": "S"} for k, _ in keys])
            if stream:
                kwargs["StreamSpecification"] = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
            return ddb.create_table(**kwargs)

        table("t-control", [("pk", "HASH")])
        table("t-ops", [("operationId", "HASH")])
        blue = table("t-blue", [("orderId", "HASH")], stream=True)
        table("t-green", [("PK", "HASH"), ("SK", "RANGE")])
        sqs = boto3.client("sqs")
        q = sqs.create_queue(QueueName="t-orders.fifo",
                             Attributes={"FifoQueue": "true", "VisibilityTimeout": "60"})["QueueUrl"]
        dlq = sqs.create_queue(QueueName="t-sync-dlq")["QueueUrl"]
        boto3.client("s3").create_bucket(Bucket="t-reports",
                                         CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
        config.ORDERS_QUEUE_URL = q
        config.SYNC_DLQ_URL = dlq
        control.ensure()
        yield {"stream_arn": blue.latest_stream_arn, "queue": q, "dlq": dlq}
