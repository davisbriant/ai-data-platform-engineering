import boto3
import botocore
import simplejson as json
import awswrangler as wr
wr.engine.set('python')
import pandas as pd
from datetime import date, datetime, time, timedelta

class s3Utils:
    def __init__(self, config):
        self.config = config
        aws_cfg = config.get('aws') or {}

        # Only pass explicit credentials if they are non-empty; passing ''
        # would override the default credential chain (env / mounted
        # ~/.aws credentials / IAM role) and break authentication.
        session_kwargs = {}
        region = aws_cfg.get('region') or None
        if region:
            session_kwargs['region_name'] = region
        key_id = aws_cfg.get('keyId') or None
        if key_id:
            session_kwargs['aws_access_key_id'] = key_id
        secret = aws_cfg.get('secretAccessKey') or None
        if secret:
            session_kwargs['aws_secret_access_key'] = secret

        # Default credential chain unless explicit (non-empty) keys supplied above.
        self.session = boto3.session.Session(**session_kwargs)

        # Fall back to the session's resolved region; fail loudly if unavailable.
        self.region = region or self.session.region_name
        if not self.region:
            raise ValueError(
                "s3Utils: no region resolved from config['aws']['region'] or "
                "boto3.session.Session().region_name; set AWS_DEFAULT_REGION / "
                "AWS_REGION or pass config['aws']['region']"
            )

        self.bucket = config['s3']['bucket']
        self.prefix = config['s3']['prefix']
        self.source_prefix = config['s3'].get('source_prefix', None)

    def getS3(self):
        resource = self.session.resource('s3')
        return resource

    def deleteFromS3(self, key):
        obj = self.getS3().Object(self.bucket,f"{self.prefix}{key}")
        obj.delete()
        msg = "{}/{} deleted".format(self.bucket, f"{self.prefix}{key}")
        return msg
            
    def writeToS3(self, data, key):
        s3 = self.getS3().Bucket(self.bucket)
        dump_s3 = lambda obj, f: s3.Object(key=f).put(Body=obj)
        print("writing data to s3 location {}/{}".format(self.bucket,f"{self.prefix}{key}"))
        dump_s3(data, f"{self.prefix}{key}")
  
    def getFromS3(self, key):
        obj = self.getS3().ObjectSummary(self.bucket,f"{self.prefix}{key}")
        return obj

    def readFromS3(self, key):
        obj = self.getS3().Object(self.bucket,f"{self.prefix}{key}")
        json.load_s3 = lambda f: json.loads(f.get()['Body'].read().decode('utf-8'))
        data = json.load_s3(obj)
        return data

    def listObjectsFromS3(self, prefix):
        client = self.getS3().meta.client
        response = client.list_objects_v2(
            Bucket=self.bucket,
            Prefix=prefix
        )
        return response

    def getSession(self):
        return self.session

    def csvToJsonS3(self, path, file):
        convertedAt = datetime.now()
        session = self.getSession()
        csv_path = f's3://{self.bucket}/{self.source_prefix}/{path}/csv/{file}.csv'
        json_path = f's3://{self.bucket}/{self.source_prefix}/{path}/json/{convertedAt}/{file}.json'
        df = wr.s3.read_csv(path = [csv_path], boto3_session = session)
        wr.s3.to_json(
            df = df, 
            path = json_path,
            orient = 'records',
            lines = True,
            boto3_session = session
        )
        msg =  f'{csv_path} converted to {json_path} successfully!'
        return msg
        
    def uploadFileToS3(self, localFilePath, s3Key):
        """
        Upload a file from local path to S3 using boto3
        """
        try:
            s3 = self.getS3()
            s3.Bucket(self.bucket).upload_file(localFilePath, f"{self.prefix}{s3Key}")
            print(f"File uploaded successfully to s3://{self.bucket}/{self.prefix}{s3Key}")
            return True
        except Exception as e:
            print(f"Error uploading file to S3: {str(e)}")
            raise