# Cumulus: Efficient Filesystem Backup to the Cloud
# Copyright (C) 2008-2010 The Cumulus Developers
# See the AUTHORS file for a list of contributors.
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation; either version 2 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License along
# with this program; if not, write to the Free Software Foundation, Inc.,
# 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

"""Amazon S3 storage backend.  Uses a URL of the form s3://BUCKET/PATH/."""

from __future__ import division, print_function, unicode_literals

import functools
import inspect
import shutil
import tempfile

import boto3
from botocore.exceptions import ClientError, NoRegionError

import cumulus.store


def _not_found(error):
    """Return true if a boto3 ClientError reports a missing object or bucket."""
    if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404:
        return True
    code = error.response.get("Error", {}).get("Code")
    return code in ("404", "NoSuchBucket", "NoSuchKey", "NotFound")


def throw_notfound(method):
    """Decorator to convert a 404 error into a cumulus.store.NotFoundError."""
    if inspect.isgeneratorfunction(method):
        @functools.wraps(method)
        def generator(*args, **kwargs):
            try:
                for item in method(*args, **kwargs):
                    yield item
            except ClientError as e:
                if _not_found(e):
                    raise cumulus.store.NotFoundError(str(e))
                raise
        return generator

    @functools.wraps(method)
    def f(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except ClientError as e:
            if _not_found(e):
                raise cumulus.store.NotFoundError(str(e))
            raise
    return f


class Store(cumulus.store.Store):
    def __init__(self, url):
        super(Store, self).__init__(url)
        try:
            self.client = boto3.client("s3")
        except NoRegionError:
            # boto2 did not require a region; keep s3:// URLs usable without
            # one by falling back to the classic S3 endpoint.
            self.client = boto3.client("s3", region_name="us-east-1")
        self.bucket_name = url.hostname
        self._ensure_bucket()
        self.prefix = url.path
        if not self.prefix.endswith("/"):
            self.prefix += "/"
        self.prefix = self.prefix.lstrip("/")
        self.scan_cache = {}

    def _ensure_bucket(self):
        try:
            self.client.head_bucket(Bucket=self.bucket_name)
            return
        except ClientError as e:
            if not _not_found(e):
                raise

        kwargs = {"Bucket": self.bucket_name}
        region = self.client.meta.region_name
        if region and region != "us-east-1":
            kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
        try:
            self.client.create_bucket(**kwargs)
        except ClientError as e:
            # A concurrent creation of our own bucket is harmless.
            if e.response.get("Error", {}).get("Code") != "BucketAlreadyOwnedByYou":
                raise

    def _fullpath(self, path, is_directory=False):
        fullpath = self.prefix + path
        if is_directory and not fullpath.endswith("/"):
            fullpath += "/"
        return fullpath

    @throw_notfound
    def scan(self, path):
        prefix = self._fullpath(path, is_directory=True)
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                assert obj["Key"].startswith(prefix)
                self.scan_cache[obj["Key"]] = int(obj["Size"])

    @throw_notfound
    def list(self, path):
        prefix = self._fullpath(path, is_directory=True)
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                assert obj["Key"].startswith(prefix)
                yield obj["Key"][len(prefix):]

    @throw_notfound
    def get(self, path):
        response = self.client.get_object(Bucket=self.bucket_name,
                                          Key=self._fullpath(path))
        fp = tempfile.TemporaryFile()
        try:
            shutil.copyfileobj(response["Body"], fp, 1024 * 1024)
            fp.seek(0)
            return fp
        except Exception:
            fp.close()
            raise
        finally:
            response["Body"].close()

    @throw_notfound
    def put(self, path, fp):
        self.client.upload_fileobj(fp, self.bucket_name,
                                   self._fullpath(path))

    @throw_notfound
    def delete(self, path):
        self.client.delete_object(Bucket=self.bucket_name,
                                  Key=self._fullpath(path))

    @throw_notfound
    def stat(self, path):
        path = self._fullpath(path)
        if path in self.scan_cache:
            return {'size': self.scan_cache[path]}

        response = self.client.head_object(Bucket=self.bucket_name, Key=path)
        return {'size': int(response['ContentLength'])}
