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

"""Tests for the boto3-backed cumulus.store.s3 module.

Run from the python/ directory:

    python3 -m unittest discover -s test
"""

from __future__ import division, print_function, unicode_literals

import io
import unittest
from unittest import mock
from urllib.parse import urlsplit

import boto3
from botocore.stub import Stubber

import cumulus.store
from cumulus.store import s3 as s3mod


class S3StoreTests(unittest.TestCase):
    def _make_store(self, region="us-east-1", bucket="bucket", path="pre/fix",
                    create=False, create_config=None, create_error=None):
        """Build a Store against a Stubber-backed S3 client."""
        client = boto3.client("s3", region_name=region)
        stubber = Stubber(client)

        patcher = mock.patch.object(s3mod.boto3, "client",
                                    return_value=client)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(stubber.deactivate)

        if create:
            stubber.add_client_error(
                "head_bucket", service_error_code="404",
                http_status_code=404,
                expected_params={"Bucket": bucket})
            expected = {"Bucket": bucket}
            if create_config is not None:
                expected["CreateBucketConfiguration"] = create_config
            if create_error is not None:
                stubber.add_client_error(
                    "create_bucket", service_error_code=create_error,
                    http_status_code=409, expected_params=expected)
            else:
                stubber.add_response("create_bucket", {}, expected)
        else:
            stubber.add_response("head_bucket", {}, {"Bucket": bucket})

        stubber.activate()
        store = s3mod.Store(urlsplit("s3://%s/%s" % (bucket, path)))
        return store, stubber, client

    def _list_response(self, keys, truncated=False, token=None):
        response = {
            "IsTruncated": truncated,
            "Contents": [{"Key": key, "Size": size}
                         for (key, size) in keys],
        }
        if token is not None:
            response["NextContinuationToken"] = token
        return response

    def test_scan_and_cached_stat(self):
        store, stubber, _ = self._make_store()
        stubber.add_response(
            "list_objects_v2",
            self._list_response([("pre/fix/segments/a.tar", 123),
                                 ("pre/fix/meta/b.meta", 7)]),
            {"Bucket": "bucket", "Prefix": "pre/fix/"})

        store.scan("")
        self.assertEqual(store.scan_cache,
                         {"pre/fix/segments/a.tar": 123,
                          "pre/fix/meta/b.meta": 7})
        # Served from the scan cache; no head_object stub is registered.
        self.assertEqual(store.stat("segments/a.tar"), {"size": 123})
        stubber.assert_no_pending_responses()

    def test_scan_paginates(self):
        store, stubber, _ = self._make_store(bucket="newbucket",
                                             region="us-west-2",
                                             path="p", create=True,
                                             create_config={
                                                 "LocationConstraint":
                                                     "us-west-2"})
        stubber.add_response(
            "list_objects_v2",
            self._list_response([("p/a", 1)], truncated=True, token="tok"),
            {"Bucket": "newbucket", "Prefix": "p/"})
        stubber.add_response(
            "list_objects_v2",
            self._list_response([("p/b", 2)]),
            {"Bucket": "newbucket", "Prefix": "p/",
             "ContinuationToken": "tok"})

        store.scan("")
        self.assertEqual(store.scan_cache, {"p/a": 1, "p/b": 2})
        stubber.assert_no_pending_responses()

    def test_stat_head_object(self):
        store, stubber, _ = self._make_store()
        stubber.add_response("head_object", {"ContentLength": 456},
                             {"Bucket": "bucket", "Key": "pre/fix/other"})
        self.assertEqual(store.stat("other"), {"size": 456})
        stubber.assert_no_pending_responses()

    def test_stat_not_found(self):
        store, stubber, _ = self._make_store()
        stubber.add_client_error(
            "head_object", service_error_code="404", http_status_code=404,
            expected_params={"Bucket": "bucket", "Key": "pre/fix/missing"})
        with self.assertRaises(cumulus.store.NotFoundError):
            store.stat("missing")

    def test_list(self):
        store, stubber, _ = self._make_store()
        stubber.add_response(
            "list_objects_v2",
            self._list_response([("pre/fix/segments/c.tar", 1)]),
            {"Bucket": "bucket", "Prefix": "pre/fix/"})
        self.assertEqual(list(store.list("")), ["segments/c.tar"])
        stubber.assert_no_pending_responses()

    def test_list_not_found_is_raised_while_iterating(self):
        store, stubber, _ = self._make_store()
        stubber.add_client_error(
            "list_objects_v2", service_error_code="NoSuchBucket",
            http_status_code=404,
            expected_params={"Bucket": "bucket", "Prefix": "pre/fix/"})
        with self.assertRaises(cumulus.store.NotFoundError):
            list(store.list(""))

    def test_get(self):
        store, stubber, _ = self._make_store()
        body = io.BytesIO(b"hello world")
        stubber.add_response(
            "get_object", {"Body": body},
            {"Bucket": "bucket", "Key": "pre/fix/segments/c.tar"})
        fp = store.get("segments/c.tar")
        try:
            self.assertEqual(fp.read(), b"hello world")
        finally:
            fp.close()
        self.assertTrue(body.closed)
        stubber.assert_no_pending_responses()

    def test_get_not_found(self):
        store, stubber, _ = self._make_store()
        stubber.add_client_error(
            "get_object", service_error_code="NoSuchKey",
            service_message="missing", http_status_code=404,
            expected_params={"Bucket": "bucket", "Key": "pre/fix/nope"})
        with self.assertRaises(cumulus.store.NotFoundError):
            store.get("nope")

    def test_delete(self):
        store, stubber, _ = self._make_store()
        stubber.add_response(
            "delete_object", {},
            {"Bucket": "bucket", "Key": "pre/fix/segments/c.tar"})
        store.delete("segments/c.tar")
        stubber.assert_no_pending_responses()

    def test_put_uses_full_key(self):
        store, _, client = self._make_store()
        client.upload_fileobj = mock.Mock()
        fp = io.BytesIO(b"segment data")
        store.put("segments/d.tar", fp)
        client.upload_fileobj.assert_called_once_with(
            fp, "bucket", "pre/fix/segments/d.tar")

    def test_missing_bucket_is_created(self):
        _, stubber, _ = self._make_store(region="us-west-2", bucket="new",
                                         create=True,
                                         create_config={
                                             "LocationConstraint":
                                                 "us-west-2"})
        stubber.assert_no_pending_responses()

    def test_concurrent_bucket_creation_is_ignored(self):
        self._make_store(bucket="new", create=True,
                         create_error="BucketAlreadyOwnedByYou")


if __name__ == "__main__":
    unittest.main()
