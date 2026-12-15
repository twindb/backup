"""Amazon S3 destination configuration"""

from twindb_backup import INTERVALS
from twindb_backup.configuration.exceptions import ConfigurationError


STORAGE_CLASS_OPTIONS = {f"{interval}_storage_class": interval for interval in INTERVALS}


class S3Config:
    """Amazon S3 configuration."""

    def __init__(
        self,
        aws_access_key_id,
        aws_secret_access_key,
        bucket,
        aws_default_region="us-east-1",
        **options,
    ):

        self._aws_access_key_id = aws_access_key_id
        self._aws_secret_access_key = aws_secret_access_key
        self._bucket = bucket
        self._aws_default_region = aws_default_region
        self.storage_classes = {}
        for option, value in options.items():
            if option not in STORAGE_CLASS_OPTIONS or not value:
                raise ConfigurationError(f"Invalid [s3] option or empty value for {option}")
            self.storage_classes[STORAGE_CLASS_OPTIONS[option]] = value

    @property
    def aws_access_key_id(self):
        """AWS_ACCESS_KEY_ID"""
        return self._aws_access_key_id

    @property
    def aws_secret_access_key(self):
        """AWS_SECRET_ACCESS_KEY"""
        return self._aws_secret_access_key

    @property
    def bucket(self):
        """S3 bucket"""
        return self._bucket

    @property
    def aws_default_region(self):
        """AWS_DEFAULT_REGION"""
        return self._aws_default_region
