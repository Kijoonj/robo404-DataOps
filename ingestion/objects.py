"""Write-once object storage. S3 errors surface as OSError so callers can retry."""
import os
from pathlib import Path


class LocalObjects:
    """Directory-backed store for stream-test and unit tests."""

    def __init__(self, root):
        self.root = Path(root)

    def get(self, key):
        path = self.root / key
        return path.read_bytes() if path.is_file() else None

    def put(self, key, data):
        """Create the object. Return False if the key already exists."""
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with path.open("xb") as stream:
                stream.write(data)
        except FileExistsError:
            return False
        return True


class S3Objects:
    def __init__(self):
        import boto3
        from botocore.config import Config
        self.bucket = os.getenv("S3_BUCKET", "robo404")
        self.client = boto3.client(
            "s3", endpoint_url=os.environ["S3_ENDPOINT_URL"], region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=15,
                          retries={"mode": "standard", "max_attempts": 3}))

    def _call(self, name, absent, **arguments):
        from botocore.exceptions import BotoCoreError, ClientError
        try:
            return getattr(self.client, name)(Bucket=self.bucket, **arguments)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] == absent \
                    and error.response["Error"]["Code"] != "NoSuchBucket":
                return None
            raise OSError(f"S3 {name} failed: {error}") from error
        except BotoCoreError as error:
            raise OSError(f"S3 {name} failed: {error}") from error

    def get(self, key):
        from botocore.exceptions import BotoCoreError
        response = self._call("get_object", 404, Key=key)
        try:
            return response["Body"].read() if response else None
        except BotoCoreError as error:
            raise OSError(f"S3 read failed: {error}") from error

    def put(self, key, data):
        return self._call("put_object", 412, Key=key, Body=data, IfNoneMatch="*") is not None
