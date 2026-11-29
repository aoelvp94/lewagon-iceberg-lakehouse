#!/bin/sh
# Create the two buckets: landing (source drops) and warehouse (Iceberg files).
# Runs once in the amazon/aws-cli image: RustFS speaks the S3 API, so the AWS CLI just works.
set -e
S3="aws --endpoint-url http://rustfs:9000"
until $S3 s3 ls >/dev/null 2>&1; do sleep 1; done
for bucket in landing warehouse; do
  $S3 s3 mb "s3://$bucket" >/dev/null 2>&1 || true   # already exists on restart: fine
done
$S3 s3 ls
echo "buckets ready"
