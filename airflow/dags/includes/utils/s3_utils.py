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
        self.region = config['aws']['region']
        self.bucket = config['s3']['bucket']
        self.prefix = config['s3']['prefix']
        self.source_prefix = config['s3'].get('source_prefix', None)

    def getS3(self):
        resource = boto3.resource('s3')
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
        session = boto3.Session(
            region_name=self.region,
        )
        return session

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