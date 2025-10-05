import pathlib
import unittest

import dotenv
from unittest.mock import Mock, patch
from boto_robot.base import UploadToAmazon
from boto_robot import BASE_DIR


class TestUpload(unittest.TestCase):
    def setUp(self):
        dotenv.load_dotenv(BASE_DIR / '.env')
        folder = pathlib.Path(__file__).parent.joinpath('data')
        folder.mkdir(exist_ok=True)

        self.file_to_create = folder.joinpath('testfile.txt')
        self.file_to_create.write_text("This is a test file.")

        self.mocked_boto = Mock()
        self.boto_patch = patch(
            "django_extensions.management.commands.sync_s3.boto3",
            create=True,
            boto=self.mocked_boto,
        )
        self.boto_patch.start()

    def test_upload(self):
        instance = UploadToAmazon([str(self.file_to_create.parent)])

    def tearDown(self):
        self.boto_patch.stop()

        parent = self.file_to_create.parent
        if self.file_to_create.exists():
            self.file_to_create.unlink()

        # Remove the directory if it's empty
        if parent.exists() and not any(parent.iterdir()):
            parent.rmdir()
