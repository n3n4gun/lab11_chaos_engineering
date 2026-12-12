"""Минимальный клиент S3 и SQS для локального стенда."""
import io
import json
import os

import boto3
import pandas as pd


class CloudDataClient:
    def __init__(self, use_localstack=True):
        if not use_localstack:
            raise ValueError('Этот учебный проект поддерживает только LocalStack')
        options = dict(endpoint_url=os.getenv('LOCALSTACK_ENDPOINT', 'http://localhost:4566'),
                       aws_access_key_id='test', aws_secret_access_key='test',
                       region_name='us-east-1')
        self.s3 = boto3.client('s3', **options)
        self.sqs = boto3.client('sqs', **options)

    def create_bucket(self, name):
        self.s3.create_bucket(Bucket=name)

    def create_queue(self, name):
        return self.sqs.create_queue(QueueName=name)['QueueUrl']

    def upload_csv_to_s3(self, dataframe, bucket_name, file_key):
        self.s3.put_object(Bucket=bucket_name, Key=file_key,
                           Body=dataframe.to_csv(index=False).encode('utf-8'))
        return True

    def download_csv_from_s3(self, bucket_name, file_key):
        response = self.s3.get_object(Bucket=bucket_name, Key=file_key)
        return pd.read_csv(io.BytesIO(response['Body'].read()))

    def send_message(self, queue_url, message):
        self.sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(message, ensure_ascii=False))
        return True

    def receive_messages(self, queue_url, max_messages=10):
        return self.sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=max_messages,
                                        WaitTimeSeconds=0).get('Messages', [])

    def queue_size(self, queue_url):
        attrs = self.sqs.get_queue_attributes(QueueUrl=queue_url,
                     AttributeNames=['ApproximateNumberOfMessages'])['Attributes']
        return int(attrs['ApproximateNumberOfMessages'])
