import argparse
import datetime
import email
import gzip
import logging
import mimetypes
import os
import pathlib
import time
from io import BytesIO

import boto3
import dotenv
from boto3.s3 import transfer
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

from boto_robot import BASE_DIR

dotenv.load_dotenv(BASE_DIR / '.env')

logging.basicConfig(level=logging.INFO)

logger = logging.getLogger(__name__)


GZIP_CONTENT_TYPES = [
    'text/css',
    'application/javascript',
    'application/x-javascript',
    'text/javascript',
    'image/svg+xml',
    'text/plain',
    'text/x-component',
    'application/json',
    'application/xhtml+xml',
    'application/xml'
]


class UploadToAmazon:
    AWS_S3_ACCESS_KEY_ID = os.getenv('AWS_S3_ACCESS_KEY_ID')

    AWS_S3_SECRET_ACCESS_KEY = os.getenv('AWS_S3_SECRET_ACCESS_KEY')

    AWS_STORAGE_BUCKET_NAME = os.getenv('AWS_STORAGE_BUCKET_NAME')

    AWS_S3_REGION_NAME = os.getenv('AWS_S3_REGION_NAME', 'us-east-1')

    SYNC_S3_RENAME_GZIP_EXT = os.getenv('SYNC_S3_RENAME_GZIP_EXT', 'gz')

    GZIP_CONTENT_TYPES = (
        "text/css",
        "application/javascript",
        "application/x-javascript",
        "text/javascript",
    )

    def __init__(self, directories: list[str], s3host: str = None, dry_run: bool = False, prefix: str = None, default_acl: str = None, force_upload: bool = False, gzip: bool = False, expires: bool = False, renamegzip: bool = False):
        self.directories = directories
        self.media_only = False
        self.static_only = False
        self.filter_list = []  # type: list[str]
        self.prefix = prefix
        self.force_upload = force_upload
        self.gzip = False
        self.expires = False
        self.skip_count = 0
        self.upload_count = 0
        self.uploaded_files = []  # type: list[str]
        self.default_acl = None
        self.using_dir = None

        has_access_keys = all([
            self.AWS_S3_ACCESS_KEY_ID is not None,
            self.AWS_S3_SECRET_ACCESS_KEY is not None
        ])

        if not has_access_keys:
            raise Exception(
                'Missing AWS_S3_ACCESS_KEY_ID and/or '
                'AWS_S3_SECRET_ACCESS_KEY in your settings file'
            )

        if not self.AWS_STORAGE_BUCKET_NAME:
            raise Exception(
                'Missing AWS_STORAGE_BUCKET_NAME '
                'in your settings file'
            )

        self.prefix = prefix
        self.default_acl = default_acl
        self.force_upload = force_upload
        self.gzip = gzip
        self.expires = expires
        self.renamegzip = renamegzip
        self.s3host = s3host

        self._walk_folders(dry_run=dry_run)

    def _create_s3_connection(self):
        """Creates a new connection to S3"""
        session_config = {
            'aws_access_key_id': self.AWS_S3_ACCESS_KEY_ID,
            'aws_secret_access_key': self.AWS_S3_SECRET_ACCESS_KEY,
        }

        if self.AWS_S3_REGION_NAME:
            session_config['region_name'] = self.AWS_S3_REGION_NAME

        session = boto3.Session(**session_config)

        client_config = {}

        if self.s3host:
            if not self.s3host.startswith(('http://', 'https://')):
                self.s3host = f'https://{self.s3host}'

            client_config['endpoint_url'] = self.s3host
            # Configure for S3-compatible services
            # that use path-style addressing
            client_config['config'] = boto3.session.Config(
                s3={
                    'addressing_style': 'path'
                }
            )

        client = session.client('s3', **client_config)
        resource = session.resource('s3', **client_config)

        # This is a trap because if always returns an object
        # even if the bucket does not exist. We need to explicitly
        # test if the bucket exists by calling head_bucket -- see below
        bucket = resource.Bucket(self.AWS_STORAGE_BUCKET_NAME)

        try:
            client.head_bucket(Bucket=self.AWS_STORAGE_BUCKET_NAME)

            logging.info(
                "✓ Connected to existing "
                f"bucket: {self.AWS_STORAGE_BUCKET_NAME}"
            )
        except ClientError as e:
            # If the bucket does not exist we receive
            # a 404 code and that will be the trigger
            # that will be using to create a new bucket
            error_code = e.response['Error']['Code']

            if error_code == '404':
                logging.info(
                    f"Bucket {self.AWS_STORAGE_BUCKET_NAME} "
                    "not found. Attempting to create..."
                )

                try:
                    create_bucket_config = {}

                    # For regions other than us-east-1, we need to specify LocationConstraint
                    if self.AWS_S3_REGION_NAME and self.AWS_S3_REGION_NAME != 'us-east-1':
                        create_bucket_config['CreateBucketConfiguration'] = {
                            'LocationConstraint': self.AWS_S3_REGION_NAME
                        }

                    client.create_bucket(
                        Bucket=self.AWS_STORAGE_BUCKET_NAME,
                        **create_bucket_config
                    )

                    waiter = client.get_waiter('bucket_exists')
                    waiter.wait(
                        Bucket=self.AWS_STORAGE_BUCKET_NAME,
                        WaiterConfig={'Delay': 2, 'MaxAttempts': 30}
                    )

                    logging.info(
                        f"✓ Created bucket: {self.AWS_STORAGE_BUCKET_NAME}")
                except ClientError as creation_error:
                    raise Exception(
                        f"Failed to create bucket '{self.AWS_STORAGE_BUCKET_NAME}': "
                        f"{creation_error.response['Error']['Message']}"
                    )
            elif error_code == '403':
                raise Exception(
                    f"Access denied to bucket '{self.AWS_STORAGE_BUCKET_NAME}'. "
                    f"Check your AWS credentials and bucket permissions."
                )
            else:
                raise Exception(
                    f"Failed to access bucket '{self.AWS_STORAGE_BUCKET_NAME}': "
                    f"{e.response['Error']['Message']}"
                )

        logging.info(f"Uploads will go to bucket: {bucket.name}")

        return client, bucket

    def _handle_upload(self, root, dirs, files, **params):
        """Function that uploads the directory and files to S3"""
        client = params.get('client')
        # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3/bucket/index.html
        bucket = params.get('bucket')

        root = pathlib.Path(root)
        if root.name in self.filter_list:
            logging.info(f"    x Skipping directory: {root.name}")
            return

        # The main directory in which the file is located:
        # e.g. media/, static/
        directory = pathlib.Path(params.get('directory', ''))

        if str(directory).endswith(os.path.sep):
            directory = directory.joinpath(os.path.sep)

        extra_args = {'ContentType': 'application/octet-stream'}
        extra_args.update(
            **{
                'ACL': 'public-read'
            }
        )

        is_dry_run = params.get('dry_run', False)

        # NOTE: filename is the string filepath
        for filename in files:
            if filename in self.filter_list:
                continue

            # The full path to the file to upload
            # the actual key will be determined below
            fullpath = root.joinpath(filename)
            if fullpath.is_dir():
                continue

            # Get the parts of the path to the file
            # and create a relative path to the file
            # e.g. media/2010/01/01/file.txt
            list_parts = list(root.parts)
            parts = list_parts[list_parts.index(directory.name):]
            relative_path = '/'.join(parts)

            # This creates the final key or path that
            # will be used to save the file in s3
            file_key = f'{relative_path}/{filename}'

            if is_dry_run:
                logging.info(f"    + Would upload {filename} to {file_key}")
                continue

            # The files can be prefixed under a specific
            # main directory for organization
            if self.prefix:
                file_key = f'{self.prefix}/{file_key}'

            # Checks if the file on S3 is older
            # than the local files and if so uploads
            # it to the bucket
            if not self.force_upload:
                try:
                    result = client.head_object(
                        Bucket=self.AWS_STORAGE_BUCKET_NAME,
                        Key=file_key
                    )
                except ClientError as e:
                    # If the file does not exist in the bucket,
                    # head_object will return a 404 error
                    # we can safely ignore this and proceed
                    # to upload the file anyways
                    pass
                else:
                    if result:
                        # type: datetime.datetime
                        s3_last_modified = result['LastModified']

                        file_timestamp = os.stat(fullpath).st_mtime
                        file_datetime = datetime.datetime.fromtimestamp(
                            file_timestamp,
                            tz=datetime.timezone.utc
                        )

                        if file_datetime < s3_last_modified:
                            self.skip_count += 1
                            logging.info(
                                f"    + File {file_key} has not been modified "
                                "since last being uploaded"
                            )
                            continue

            content_type = mimetypes.guess_type(filename)[0]
            if content_type:
                extra_args.update(**{'ContentType': content_type})

            with open(fullpath, mode='rb') as f:
                file_size = os.fstat(f.fileno()).st_size
                file_data = f.read()

                if self.gzip:
                    # Gzip only if file is large enough (>1K is recommended)
                    # and only if file is a common text type (not a binary file)
                    file_constraints = all([
                        file_size > 1024,
                        content_type in self.GZIP_CONTENT_TYPES
                    ])

                    if file_constraints:
                        file_data = self._compress_string(file_data)
                        if self.renamegzip:
                            # If rename_gzip is True, then rename the file
                            # by appending an extension (like '.gz)' to
                            # original filename
                            file_key = f'{file_key}.{self.SYNC_S3_RENAME_GZIP_EXT}'

                    extra_args["ContentEncoding"] = 'gzip'

                    logging.info(
                        f"Gzipped file: {file_size / 1024} "
                        f"to {file_data / 1024}"
                    )

                if self.expires:
                    time_value = time.mktime(
                        (
                            datetime.datetime.now() +
                            datetime.timedelta(days=365 * 2)
                        ).timetuple()
                    )

                    # HTTP/1.0
                    email.utils.formatdate(time_value)
                    extra_args['Expires'] = f'{time_value} GMT'

                    # HTTP/1.1
                    extra_args['CacheControl'] = f'max-age {3600 * 24 * 365 * 2}'

                    logging.info(f"Expires: {extra_args['Expires']}")
                    logging.info(
                        f"Cache control: {extra_args['CacheControl']}")

                try:
                    if file_size > 100 * 1024 * 1024:  # 100MB threshold
                        config = transfer.TransferConfig(
                            multipart_threshold=1024 * 25,  # 25MB
                            max_concurrency=10,
                            multipart_chunksize=1024 * 25,
                            use_threads=True
                        )

                        client.upload_file(
                            Filename=str(fullpath),
                            Bucket=self.AWS_STORAGE_BUCKET_NAME,
                            Key=file_key,
                            ExtraArgs=extra_args,
                            Config=config
                        )
                    else:
                        client.upload_file(
                            Filename=str(fullpath),
                            Bucket=self.AWS_STORAGE_BUCKET_NAME,
                            Key=file_key,
                            ExtraArgs=extra_args
                        )
                except ClientError as e:
                    logging.info(f"Failed to upload file: {filename}")
                except (ClientError, NoCredentialsError, BotoCoreError) as e:
                    logging.error(str(e))
                    raise
                else:
                    self.upload_count += 1
                    self.uploaded_files.append(fullpath)

                    logging.info(
                        f"    + OK Uploaded {filename} to {file_key}"
                    )

    def _walk_folders(self, dry_run=False):
        """Method used to walk the static and media folders
        in order to discover the files that should be uploaded to S3"""
        client, bucket = self._create_s3_connection()

        params = {
            'client': client,
            'bucket': bucket,
            'directory': None,
            'dry_run': dry_run
        }

        for directory in self.directories:
            # There can be a case where the user
            # for example does not set static root
            # for example and the directory is then None
            if directory is None:
                continue

            params['directory'] = directory
            for root, dirs, files in os.walk(directory):
                if (len(files) > 0):
                    logging.info(
                        f"\n  - Found {len(files)} files in {root} and {len(dirs)} directories"
                    )
                self._handle_upload(root, dirs, files, **params)

    def _compress_string(self, content):
        """Helper function that Gzips a given
        string by doing xyz"""
        buffer = BytesIO()
        gzip_file = gzip.GzipFile(mode='wb', compresslevel=6, fileobj=buffer)
        gzip_file.write(content)
        buffer.seek(0)
        gzip_file.close()
        return buffer.getvalue()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Upload files to an Amazon S3 bucket."
    )
    parser.add_argument(
        'directories',
        metavar='DIR',
        type=str,
        nargs='+',
        help='Directories to upload to S3'
    )
    parser.add_argument(
        '--s3host',
        type=str,
        default=None,
        help='Custom S3 host (for S3-compatible services)'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Perform a trial run with no changes made'
    )
    parser.add_argument(
        '--prefix',
        type=str,
        default=None,
        help='Prefix to add to all uploaded files'
    )
    parser.add_argument(
        '--default-acl',
        type=str,
        default='public-read',
        help='Default ACL for uploaded files (default: public-read)'
    )
    parser.add_argument(
        '--force-upload',
        action='store_true',
        help='Force upload of all files, even if not modified'
    )
    parser.add_argument(
        '--gzip',
        action='store_true',
        help='Gzip files before uploading if applicable'
    )
    parser.add_argument(
        '--expires',
        action='store_true',
        help='Set far-future Expires and Cache-Control headers on files'
    )
    parser.add_argument(
        '--renamegzip',
        action='store_true',
        help='Append .gz extension to gzipped files'
    )

    args = parser.parse_args()

    uploader = UploadToAmazon(
        directories=args.directories,
        s3host=args.s3host,
        dry_run=args.dry_run,
        prefix=args.prefix,
        default_acl=args.default_acl,
        force_upload=args.force_upload,
        gzip=args.gzip,
        expires=args.expires,
        renamegzip=args.renamegzip
    )

    print(f"Uploaded {uploader.upload_count} files.")
    print(f"Skipped {uploader.skip_count} files.")
