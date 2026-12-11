# Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You may
# not use this file except in compliance with the License. A copy of the
# License is located at
#
#         http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is distributed
# on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
# express or implied. See the License for the specific language governing
# permissions and limitations under the License.

"""Integration tests for the Redshift ClusterSnapshot resource."""

import logging
import secrets
import time

import pytest

from acktest import tags
from acktest.k8s import condition
from acktest.k8s import resource as k8s
from acktest.resources import random_suffix_name
from e2e import service_marker, CRD_GROUP, CRD_VERSION, load_redshift_resource
from e2e.bootstrap_resources import get_bootstrap_resources
from e2e.replacement_values import REPLACEMENT_VALUES

RESOURCE_PLURAL = "clustersnapshots"
CLUSTER_PLURAL = "clusters"
SUBNET_GROUP_PLURAL = "clustersubnetgroups"

# A cluster takes 5-15 minutes to become available.
CLUSTER_CREATE_WAIT_PERIODS = 180
CLUSTER_CREATE_PERIOD_LENGTH = 10
CLUSTER_DELETE_WAIT_PERIODS = 120
CLUSTER_DELETE_PERIOD_LENGTH = 10

# A manual snapshot of an empty cluster takes a few minutes.
SNAPSHOT_CREATE_WAIT_PERIODS = 90
SNAPSHOT_CREATE_PERIOD_LENGTH = 10
UPDATE_WAIT_PERIODS = 24
UPDATE_PERIOD_LENGTH = 5

DELETE_WAIT_PERIODS = 12
DELETE_PERIOD_LENGTH = 10
DELETE_WAIT_AFTER_SECONDS = 10

INITIAL_RETENTION = 7
UPDATED_RETENTION = 14


@pytest.fixture(scope="module")
def redshift_client():
    import boto3
    return boto3.client("redshift")


@pytest.fixture(scope="module")
def password_secret():
    name = random_suffix_name("ack-test-snap-pw", 32)
    k8s.create_opaque_secret("default", name, "password", "Aa1" + secrets.token_hex(8))
    yield name
    k8s.delete_secret("default", name)


@pytest.fixture(scope="module")
def subnet_group():
    subnet_ids = get_bootstrap_resources().ClusterSubnetGroupVPC.public_subnets.subnet_ids
    assert len(subnet_ids) > 0, "At least one bootstrapped subnet is needed for testing"
    name = random_suffix_name("ack-test-snap-sg", 32)

    replacements = REPLACEMENT_VALUES.copy()
    replacements["CLUSTER_SUBNET_GROUP_NAME"] = name
    replacements["DESCRIPTION"] = "ACK test cluster subnet group for ClusterSnapshot"
    replacements["SUBNET_ID_1"] = subnet_ids[0]
    resource_data = load_redshift_resource(
        "cluster_subnet_group",
        additional_replacements=replacements,
    )
    ref = k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, SUBNET_GROUP_PLURAL, name, namespace="default",
    )
    k8s.create_custom_resource(ref, resource_data)
    k8s.wait_resource_consumed_by_controller(ref)
    assert k8s.wait_on_condition(
        ref, condition.CONDITION_TYPE_RESOURCE_SYNCED, "True",
        wait_periods=12, period_length=5,
    )

    yield name

    if k8s.get_resource_exists(ref):
        _, deleted = k8s.delete_custom_resource(ref, DELETE_WAIT_PERIODS, DELETE_PERIOD_LENGTH)
        assert deleted


@pytest.fixture(scope="module")
def source_cluster(subnet_group, password_secret):
    """An available cluster to take snapshots of."""
    name = random_suffix_name("ack-test-snap-cluster", 32)

    replacements = REPLACEMENT_VALUES.copy()
    replacements["CLUSTER_NAME"] = name
    replacements["CLUSTER_SUBNET_GROUP_NAME"] = subnet_group
    replacements["PASSWORD_SECRET_NAME"] = password_secret
    resource_data = load_redshift_resource("cluster", additional_replacements=replacements)
    logging.info(f"Creating source Cluster {name}")

    ref = k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, CLUSTER_PLURAL, name, namespace="default",
    )
    k8s.create_custom_resource(ref, resource_data)
    k8s.wait_resource_consumed_by_controller(ref)
    assert k8s.wait_on_condition(
        ref, condition.CONDITION_TYPE_RESOURCE_SYNCED, "True",
        wait_periods=CLUSTER_CREATE_WAIT_PERIODS,
        period_length=CLUSTER_CREATE_PERIOD_LENGTH,
    )

    yield name

    if k8s.get_resource_exists(ref):
        _, deleted = k8s.delete_custom_resource(
            ref, CLUSTER_DELETE_WAIT_PERIODS, CLUSTER_DELETE_PERIOD_LENGTH,
        )
        assert deleted


@pytest.fixture
def cluster_snapshot(source_cluster):
    name = random_suffix_name("ack-test-snap", 32)

    replacements = REPLACEMENT_VALUES.copy()
    replacements["SNAPSHOT_NAME"] = name
    replacements["CLUSTER_NAME"] = source_cluster
    replacements["RETENTION_PERIOD"] = str(INITIAL_RETENTION)
    resource_data = load_redshift_resource(
        "cluster_snapshot",
        additional_replacements=replacements,
    )
    logging.info(f"Creating ClusterSnapshot {name}")

    ref = k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, RESOURCE_PLURAL, name, namespace="default",
    )
    k8s.create_custom_resource(ref, resource_data)
    cr = k8s.wait_resource_consumed_by_controller(ref)

    yield ref, cr, name, source_cluster

    # Clean up in case the test failed before its own delete step.
    if k8s.get_resource_exists(ref):
        _, deleted = k8s.delete_custom_resource(ref, DELETE_WAIT_PERIODS, DELETE_PERIOD_LENGTH)
        assert deleted


def patch_and_wait_for_sync(ref, updates):
    """Patch the resource and wait for a reconcile that happened after the patch."""
    last_synced = condition.get_synced_last_transition_time(ref)
    k8s.patch_custom_resource(ref, updates)
    assert k8s.wait_on_condition_after(
        ref,
        condition.CONDITION_TYPE_RESOURCE_SYNCED,
        "True",
        last_transition_after=last_synced,
        wait_periods=UPDATE_WAIT_PERIODS,
        period_length=UPDATE_PERIOD_LENGTH,
    )


def describe_snapshot(redshift_client, name):
    resp = redshift_client.describe_cluster_snapshots(SnapshotIdentifier=name)
    assert len(resp["Snapshots"]) == 1
    return resp["Snapshots"][0]


@service_marker
@pytest.mark.canary
class TestClusterSnapshot:
    def test_create_update_delete(self, redshift_client, cluster_snapshot):
        ref, cr, name, cluster_name = cluster_snapshot
        assert cr is not None
        assert k8s.get_resource_exists(ref)

        # --- Create: wait for the snapshot to become available ---
        assert k8s.wait_on_condition(
            ref,
            condition.CONDITION_TYPE_RESOURCE_SYNCED,
            "True",
            wait_periods=SNAPSHOT_CREATE_WAIT_PERIODS,
            period_length=SNAPSHOT_CREATE_PERIOD_LENGTH,
        )

        cr = k8s.get_resource(ref)
        snapshot = describe_snapshot(redshift_client, name)
        assert snapshot["Status"] == "available"
        assert snapshot["SnapshotType"] == "manual"
        assert snapshot["ClusterIdentifier"] == cluster_name
        assert snapshot["ManualSnapshotRetentionPeriod"] == INITIAL_RETENTION

        # The reference resolved to the source cluster (checked against AWS
        # above). The resolved value isn't persisted: the controller clears
        # spec.clusterIdentifier while clusterIdentifierRef is set. Status is
        # filled from DescribeClusterSnapshots.
        assert cr["spec"]["identifier"] == name
        assert cr["spec"].get("clusterIdentifier") is None
        assert cr["spec"]["clusterIdentifierRef"]["from"]["name"] == cluster_name
        assert cr["status"]["status"] == "available"
        assert cr["status"]["type"] == "manual"
        assert cr["status"].get("createTime") is not None
        assert cr["status"]["ackResourceMetadata"]["arn"] == snapshot["SnapshotArn"]

        tags.assert_equal_without_ack_tags(
            expected=[{"Key": "environment", "Value": "test"}],
            actual=snapshot.get("Tags", []),
        )

        # --- Update: change the manual retention period ---
        patch_and_wait_for_sync(ref, {
            "spec": {"manualSnapshotRetentionPeriod": UPDATED_RETENTION},
        })
        snapshot = describe_snapshot(redshift_client, name)
        assert snapshot["ManualSnapshotRetentionPeriod"] == UPDATED_RETENTION
        cr = k8s.get_resource(ref)
        assert cr["spec"]["manualSnapshotRetentionPeriod"] == UPDATED_RETENTION

        # --- Update: change and add tags ---
        patch_and_wait_for_sync(ref, {
            "spec": {
                "tags": [
                    {"key": "environment", "value": "staging"},
                    {"key": "team", "value": "platform"},
                ],
            },
        })
        snapshot = describe_snapshot(redshift_client, name)
        tags.assert_equal_without_ack_tags(
            expected=[
                {"Key": "environment", "Value": "staging"},
                {"Key": "team", "Value": "platform"},
            ],
            actual=snapshot.get("Tags", []),
        )

        # --- Update: remove a tag ---
        patch_and_wait_for_sync(ref, {
            "spec": {"tags": [{"key": "team", "value": "platform"}]},
        })
        snapshot = describe_snapshot(redshift_client, name)
        tags.assert_equal_without_ack_tags(
            expected=[{"Key": "team", "Value": "platform"}],
            actual=snapshot.get("Tags", []),
        )

        # --- Delete ---
        _, deleted = k8s.delete_custom_resource(ref, DELETE_WAIT_PERIODS, DELETE_PERIOD_LENGTH)
        assert deleted
        time.sleep(DELETE_WAIT_AFTER_SECONDS)
        assert not k8s.get_resource_exists(ref)

        try:
            redshift_client.describe_cluster_snapshots(SnapshotIdentifier=name)
            assert False, "Expected ClusterSnapshotNotFoundFault"
        except redshift_client.exceptions.ClusterSnapshotNotFoundFault:
            pass
