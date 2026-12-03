"""Idempotent per-page worker Lambda for the Part 2 AWS workflow.

Computes the deterministic stand-in measurement ``area_sqft = page_no * 10``
and writes one item per ``(job_id, page_no)`` to DynamoDB using a conditional
PutItem. If the item already exists (retry or replay with the same job_id),
the existing row is left untouched and the invocation still succeeds with
``written = False``.
"""

import os

import boto3
from boto3.dynamodb.conditions import Attr

_TABLE = boto3.resource("dynamodb").Table(os.environ["RESULTS_TABLE"])


def handler(event, context):
    job_id = str(event["job_id"])
    page_no = int(event["page_no"])
    area_sqft = page_no * 10

    item = {
        "job_id": job_id,
        "page_no": page_no,
        "area_sqft": area_sqft,
    }

    try:
        _TABLE.put_item(
            Item=item,
            ConditionExpression=Attr("job_id").not_exists(),
        )
        written = True
    except _TABLE.meta.client.exceptions.ConditionalCheckFailedException:
        written = False

    return {
        "job_id": job_id,
        "page_no": page_no,
        "area_sqft": area_sqft,
        "written": written,
    }
