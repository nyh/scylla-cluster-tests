import pathlib
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from enum import Enum
from collections import defaultdict, Counter

import json
from dataclasses import dataclass, replace
from typing import List, Union

import boto3
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from performance_regression_test import PerformanceRegressionTest
from sdcm.test_config import TestConfig
from sdcm.keystore import KeyStore
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.gce_region import GceRegion
from sdcm.utils.common import skip_optional_stage
from sdcm.utils.tablets.common import set_tablets_balancing, wait_no_tablets_migration_running
from sdcm.sct_events import Severity
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.utils.decorators import latency_calculator_decorator
from sdcm import wait
from sdcm.utils.latency import calculate_latency, analyze_hdr_percentiles


class CSPopulateDistribution(Enum):
    GAUSS = "gauss"
    UNIFORM = "uniform"


@dataclass
class Workload:
    workload_type: str
    cs_cmd_tmpl: list
    cs_cmd_warm_up: list | None
    num_threads: Union[List[int], int]
    throttle_steps: list
    preload_data: bool
    drop_keyspace: bool
    wait_no_compactions: bool
    step_duration: str
    prepare_schema: bool
    test_keyspace: str = ""
    test_table: str = ""

    def __post_init__(self):
        if isinstance(self.num_threads, int):
            # If only one thread count is provided, convert it to a list
            self.num_threads = [self.num_threads]

        # Normalize throttle_steps to dict format for internal use
        # Convert string/int steps to dict: '100000' -> {rate: '100000'}
        normalized_steps = []
        for step in self.throttle_steps:
            if isinstance(step, dict):
                normalized_steps.append(step)
            elif isinstance(step, (str, int)):
                # String or int throttle value - convert to dict with rate only
                normalized_steps.append({"rate": str(step) if isinstance(step, int) else step})
            else:
                # Should not happen due to validation, but handle gracefully
                normalized_steps.append({"rate": str(step)})
        self.throttle_steps = normalized_steps


def is_latte_command(stress_cmd: Union[str, list]) -> bool:
    """Check if stress command(s) use latte tool.

    Args:
        stress_cmd: Single command string or list of command strings

    Returns:
        True if any command contains 'latte ' and ' run ', False otherwise
    """
    if not isinstance(stress_cmd, list):
        stress_cmd = [stress_cmd]
    return any("latte " in cmd and " run " in cmd for cmd in stress_cmd if isinstance(cmd, str))


class PerformanceRegressionPredefinedStepsTest(PerformanceRegressionTest):
    """
    This class presents new performance test that run gradual increased throughput steps.
    The test run steps with different throughput.
    Throughput of every step is fixed and defined hardcoded according to the load type (write, read
    and mixed). Last step is unthrottled.
    Latency for every step is received from cassandra-stress HDR file and reported in Argus and email.
    """

    # In pre_create_keyspace, replaced by the name of the S3 bucket which the test creates (s3_test_bucket_per_run).
    S3_TEST_BUCKET_PLACEHOLDER = "$s3_test_bucket"

    def setUp(self):
        super().setUp()
        self.CLUSTER_SIZE = self.params.get("n_db_nodes")
        self.REPLICATION_FACTOR = 3
        if self.params.get("s3_test_bucket_per_run"):
            if self.params.get("cluster_backend") == "gce":
                self.create_gcs_test_bucket()
            else:
                self.create_s3_test_bucket()

    def create_s3_test_bucket(self):
        """
        Create an S3 bucket for this run's object-storage keyspace, and put its name in pre_create_keyspace instead
        of S3_TEST_BUCKET_PLACEHOLDER. S3 bills requests and storage to the bucket's tags, so a bucket of the run's
        own, tagged like its instances (with its billing_project), bills the run's S3 costs to its project, which a
        shared bucket can't. The bucket allows the DB nodes' IAM role to use it, expires its objects after 14 days in
        case the cleanup fails, and is emptied and deleted when the test ends.
        """
        region = self.params.region_names[0]
        name = f"sct-s3-test-{self.test_config.test_id()}".lower()
        s3 = boto3.client("s3", region_name=region)
        location = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
        s3.create_bucket(Bucket=name, **location)
        # Cleanups run after tearDown(), so after the DB nodes, which write to the bucket, are gone.
        self.addCleanup(self.delete_s3_test_bucket, s3, name)
        tags = TestConfig.common_tags(self.params)
        s3.put_bucket_tagging(Bucket=name, Tagging={"TagSet": [{"Key": k, "Value": v} for k, v in tags.items()]})
        s3.put_bucket_lifecycle_configuration(
            Bucket=name,
            LifecycleConfiguration={
                "Rules": [
                    {
                        "ID": "expire-after-the-test",
                        "Status": "Enabled",
                        "Filter": {"Prefix": ""},
                        "Expiration": {"Days": 14},
                        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
                    }
                ]
            },
        )
        # The DB nodes access S3 with the role of their instance profile. Its own policy may not cover a new
        # bucket, so the bucket's policy allows it.
        account = boto3.client("sts").get_caller_identity()["Account"]
        role_arn = f"arn:aws:iam::{account}:role/{AwsRegion.SCT_NODES_ROLE_ARN}"
        try:
            profile = boto3.client("iam").get_instance_profile(
                InstanceProfileName=self.params.get("aws_instance_profile_name_db")
            )
            role_arn = profile["InstanceProfile"]["Roles"][0]["Arn"]
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Couldn't read the DB nodes' instance profile, assuming role %s: %s", role_arn, exc)
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "SctDbNodes",
                    "Effect": "Allow",
                    "Principal": {"AWS": role_arn},
                    "Action": "s3:*",
                    "Resource": [f"arn:aws:s3:::{name}", f"arn:aws:s3:::{name}/*"],
                }
            ],
        }
        s3.put_bucket_policy(Bucket=name, Policy=json.dumps(policy))
        self.params["pre_create_keyspace"] = [
            cmd.replace(self.S3_TEST_BUCKET_PLACEHOLDER, name) for cmd in self.params.get("pre_create_keyspace") or []
        ]
        self.log.info("Created S3 bucket %s in %s with tags %s, for role %s", name, region, tags, role_arn)

    def delete_s3_test_bucket(self, s3, name):
        """Delete all the objects of the bucket which create_s3_test_bucket() created, and the bucket."""
        try:
            deleted = 0
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=name):
                keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
                if keys:
                    s3.delete_objects(Bucket=name, Delete={"Objects": keys, "Quiet": True})
                    deleted += len(keys)
            for upload in s3.list_multipart_uploads(Bucket=name).get("Uploads", []):
                s3.abort_multipart_upload(Bucket=name, Key=upload["Key"], UploadId=upload["UploadId"])
            s3.delete_bucket(Bucket=name)
            self.log.info("Deleted S3 bucket %s and its %d objects", name, deleted)
        except Exception as exc:  # noqa: BLE001
            self.log.error("Failed to delete S3 bucket %s (its objects expire in 14 days): %s", name, exc)

    def create_gcs_test_bucket(self):
        """
        Create a GCS bucket for this run's object-storage keyspace, and put its name in pre_create_keyspace instead
        of S3_TEST_BUCKET_PLACEHOLDER - like create_s3_test_bucket() does on AWS. The bucket is labeled like the
        run's instances (with its billing_project), so that its costs can be told from the shared buckets'. It
        allows the service accounts of the DB nodes to use its objects, deletes them after 14 days in case the
        cleanup fails, and is emptied and deleted when the test ends.
        """
        region = self.params.get("gce_datacenter").split()[0]
        gce = GceRegion(region)
        name = f"sct-gcs-test-{self.test_config.test_id()}".lower()
        # The labels of the run's instances (see set_tags_as_labels() in sdcm/cluster_gce.py).
        invalid = re.compile(r"[^a-z0-9-_]")
        labels = {
            invalid.sub("_", k.lower())[:60]: invalid.sub("_", v.lower())[:60]
            for k, v in TestConfig.common_tags(self.params).items()
        }
        bucket = gce.storage_client.bucket(name)
        bucket.labels = labels
        bucket.add_lifecycle_delete_rule(age=14)
        bucket = gce.storage_client.create_bucket(bucket, location=region)
        # Cleanups run after tearDown(), so after the DB nodes, which write to the bucket, are gone.
        self.addCleanup(self.delete_gcs_test_bucket, bucket)
        # The DB nodes access GCS with the service accounts of their instances.
        members = {f"serviceAccount:{sa['email']}" for sa in KeyStore().get_gcp_service_accounts() if sa.get("email")}
        if members:
            policy = bucket.get_iam_policy(requested_policy_version=3)
            policy.bindings.append({"role": "roles/storage.objectAdmin", "members": members})
            bucket.set_iam_policy(policy)
        self.params["pre_create_keyspace"] = [
            cmd.replace(self.S3_TEST_BUCKET_PLACEHOLDER, name) for cmd in self.params.get("pre_create_keyspace") or []
        ]
        self.log.info("Created GCS bucket %s in %s with labels %s, for %s", name, region, labels, members)

    def delete_gcs_test_bucket(self, bucket):
        """Delete all the objects of the bucket which create_gcs_test_bucket() created, and the bucket."""
        try:
            deleted = 0
            blobs = list(bucket.list_blobs())
            for start in range(0, len(blobs), 100):
                bucket.delete_blobs(blobs[start : start + 100])
            deleted = len(blobs)
            bucket.delete()
            self.log.info("Deleted GCS bucket %s and its %d objects", bucket.name, deleted)
        except Exception as exc:  # noqa: BLE001
            self.log.error("Failed to delete GCS bucket %s (its objects expire in 14 days): %s", bucket.name, exc)

    def throttle_steps(self, workload_type):
        throttle_steps = self.params["perf_gradual_throttle_steps"]
        if workload_type not in throttle_steps:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"Throttle steps for '{workload_type}' test is not defined in "
                f"'perf_gradual_throttle_steps' parameter",
                severity=Severity.CRITICAL,
            ).publish()
        return throttle_steps[workload_type]

    def get_num_threads_for_workload(self, workload_type):
        """
        Get num_threads for a workload type.

        First tries to extract threads from perf_gradual_throttle_steps dict entries.
        Falls back to perf_gradual_threads if throttle steps contain only rate values.

        Args:
            workload_type: The workload type (read, write, mixed, etc.)

        Returns:
            List of thread counts or single thread count
        """
        throttle_steps = self.throttle_steps(workload_type)

        # Check if any throttle step has threads defined (dict format)
        threads_from_steps = []
        has_threads_in_steps = False

        for step in throttle_steps:
            if isinstance(step, dict) and "threads" in step:
                threads_from_steps.append(step["threads"])
                has_threads_in_steps = True
            else:
                # Step is string/int (rate only) - will need fallback
                threads_from_steps.append(None)

        if has_threads_in_steps:
            # At least some steps have threads defined
            # For steps without threads, use perf_gradual_threads as fallback
            perf_gradual_threads = self.params.get("perf_gradual_threads")
            fallback_threads = perf_gradual_threads[workload_type] if perf_gradual_threads else None

            result = [
                thread_count if thread_count is not None else fallback_threads for thread_count in threads_from_steps
            ]
            if any(t is None for t in result):
                raise ValueError(
                    f"Some steps for '{workload_type}' lack 'threads' and no perf_gradual_threads fallback is defined"
                )
            return result
        else:
            # No steps have threads - use perf_gradual_threads parameter
            return self.params["perf_gradual_threads"][workload_type]

    def step_duration(self, workload_type):
        step_duration = self.params["perf_gradual_step_duration"]
        if workload_type not in step_duration:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"Step duration for '{workload_type}' test is not defined in "
                f"'perf_gradual_step_duration' parameter",
                severity=Severity.CRITICAL,
            ).publish()
        return step_duration[workload_type]

    def get_test_table_name(self, stress_cmds) -> (str, str):
        """Resolve keyspace and table name for a stress command.

        For all stress tools (cassandra-stress, scylla-bench, cql-stress-cassandra-stress)
        the values are read from ``perf_stress_keyspace`` / ``perf_stress_table`` SCT config options.

        For latte commands the values are first looked up in ``perf_stress_keyspace`` /
        ``perf_stress_table``, then in ``latte_schema_parameters`` (``keyspace`` / ``table`` keys).
        """
        stress_cmd = stress_cmds[0] if isinstance(stress_cmds, list) else stress_cmds
        stress_tool = stress_cmd.split(" ")[0]

        keyspace = self.params.get("perf_stress_keyspace") or ""
        table = self.params.get("perf_stress_table") or ""

        if is_latte_command(stress_cmd) and (not keyspace or not table):
            if latte_schema_parameters := self.params.get("latte_schema_parameters"):
                if not keyspace:
                    keyspace = latte_schema_parameters.get("keyspace", "")
                if not table:
                    table = latte_schema_parameters.get("table", "")

        if not keyspace:
            raise ValueError(
                f"'perf_stress_keyspace' (or 'latte_schema_parameters.keyspace' for latte) is required for "
                f"'{stress_tool}' gradual performance tests. Please add it to your test YAML configuration."
            )
        if not table:
            raise ValueError(
                f"'perf_stress_table' (or 'latte_schema_parameters.table' for latte) is required for "
                f"'{stress_tool}' gradual performance tests. Please add it to your test YAML configuration."
            )
        return keyspace, table

    def test_mixed_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a mixed workload with gradual increase load
        """
        workload_type = "mixed"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_m"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_m"),
            cs_cmd_warm_up=self.params.get("stress_cmd_cache_warmup"),
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(workload=workload, test_name="test_mixed_gradual_increase_load (read:50%,write:50%)")

    def test_write_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a write workload with gradual increase load
        """
        workload_type = "write"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_w"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_w"),
            cs_cmd_warm_up=None,
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=False,
            drop_keyspace=True,
            wait_no_compactions=False,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=True,
        )
        self._base_test_workflow(workload=workload, test_name="test_write_gradual_increase_load (100% writes)")

    def test_read_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a read workload with gradual increase load
        """
        workload_type = "read"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_r"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_r"),
            cs_cmd_warm_up=self.params.get("stress_cmd_cache_warmup"),
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(workload=workload, test_name="test_read_gradual_increase_load (100% reads)")

    def test_read_disk_only_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a read workload with gradual increase load that reads data only from disk (no cache hits)
        """
        workload_type = "read_disk_only"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_read_disk"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_read_disk"),
            cs_cmd_warm_up=None,
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(
            workload=workload, test_name="test_read_disk_only_gradual_increase_load (100% reads from disk)"
        )

    def _base_test_workflow(self, workload: Workload, test_name):
        stress_num = 1  # TODO: fix it to support multiple stress cmds per loader node (useful for latte)
        num_loaders = len(self.loaders.nodes)
        if self.params.get("perf_background_stress_cmd"):
            # The background stress command needs a loader of its own (one more in n_loaders): each
            # cassandra-stress JVM pre-touches its heap (8 GB by default), and when two shared a 16 GB loader,
            # both ended 4 s after they started. The step's rate is divided between the other loaders.
            num_loaders -= 1
        self.run_fstrim_on_all_db_nodes()
        if cluster_config := self.params.get("perf_cluster_config"):
            self.set_cluster_config(cluster_config)
        if self.params.get("pre_create_keyspace"):
            self._pre_create_keyspace()
        # run a write workload as a preparation
        if workload.preload_data and not skip_optional_stage("perf_preload_data"):
            self.preload_data()
            self.run_post_prepare_cql(workload=workload)
            self.wait_no_compactions_running(n=400, sleep_time=120)
            # In the test_read performance test, we observed that even without any write operations, compactions were occurring.
            # These compactions are a result of tablet splits and can happen several minutes after the wait_no_compactions function
            # has finished.
            # To address this, we will now verify that no tablet splits or merges are active by checking the system.tablets table.
            # The new condition for system idleness requires the resize_type column to be 'none' for all relevant tablets for a
            # continuous period of three minutes.
            self.wait_for_no_tablets_splits()
            self.run_fstrim_on_all_db_nodes()

        if self.params.get("perf_gradual_disable_tablets_balancing"):
            # Tablet migrations during the steps would distort latencies; on object-storage keyspaces the cleanup
            # after a migration also creates a gossip-group S3 client on the shard, which permanently takes
            # connections away from user reads (utils/s3/client.cc rebalance_connections()).
            set_tablets_balancing(self.db_cluster.nodes[0], enabled=False)

        self.run_gradual_increase_load(
            workload=workload, stress_num=stress_num, num_loaders=num_loaders, test_name=test_name
        )

    def run_post_prepare_cql(self, workload):
        if post_prepare_cql_cmds := self.params.get("post_prepare_cql_cmds"):
            post_prepare_cql_cmds = (
                [post_prepare_cql_cmds] if isinstance(post_prepare_cql_cmds, str) else post_prepare_cql_cmds
            )
            test_table = f"{workload.test_keyspace}.{workload.test_table}"
            for post_prepare_cql_cmd in post_prepare_cql_cmds:
                if test_table not in post_prepare_cql_cmd.lower():
                    self.log.error(
                        "Post prepare cql command '%s' does not match test table '%s', skipping it.",
                        post_prepare_cql_cmd.lower(),
                        test_table,
                    )
                    continue

                self.log.debug("Execute post prepare queries: %s", post_prepare_cql_cmd)
                self._run_cql_commands(post_prepare_cql_cmd)

    def preload_data(self, compaction_strategy=None):
        population_commands: list = self.params.get("prepare_write_cmd")

        self.log.info("Population c-s commands: %s", population_commands)
        # Check if it should be round_robin across loaders
        params = {}
        stress_queue = []
        if self.params.get("round_robin"):
            self.log.debug("Populating data using round_robin")
            params.update({"stress_num": 1, "round_robin": True})
        if compaction_strategy:
            self.log.debug("Next compaction strategy will be used %s", compaction_strategy)
            params["compaction_strategy"] = compaction_strategy

        for stress_cmd in population_commands:
            params.update(
                {
                    "stress_cmd": stress_cmd,
                    "duration": self.params.get("prepare_stress_duration"),
                }
            )
            # Run all stress commands
            params.update(dict(stats_aggregate_cmds=False))
            self.log.debug("RUNNING stress cmd: {}".format(stress_cmd))
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            self.get_stress_results(queue=stress, store_results=False)

        self.log.info("Dataset has been populated")

    def prepare_schema(self, workload: Workload):
        if workload.prepare_schema and (prepare_stress_cmd := self.params.get("prepare_stress_cmd")):
            if self.params.get("pre_create_keyspace"):
                # The write workload drops the keyspace after every step. Recreate it with the configured options
                # (e.g. S3 storage) before cassandra-stress gets a chance to recreate it with the defaults.
                self._pre_create_keyspace()
            self.log.info("Preparing schema using command: %s", prepare_stress_cmd)
            params = {"stress_cmd": prepare_stress_cmd, "round_robin": True, "stats_aggregate_cmds": False}
            try:
                stress_result = self.run_stress_thread(**params)
                self.get_stress_results(queue=stress_result, store_results=False)
            except Exception as exc:  # noqa: BLE001
                self.log.error("Failed to prepare schema using command: %s. Exception: %s", prepare_stress_cmd, exc)
                raise

            self.log.info("Schema has been prepared")
            self.run_post_prepare_cql(workload=workload)

    def check_latency_during_steps(self, step):
        if not pathlib.Path(self.latency_results_file).exists():
            # latency_calculator_decorator() failed, and reported it (e.g., the monitor node failed): go on with the
            # next steps rather than end the test.
            self.log.error("Step %s: no latency results in %s", step, self.latency_results_file)
            return {step: {"step": step, "legend": "", "cycles": []}}
        with open(self.latency_results_file, encoding="utf-8") as file:
            latency_results = json.load(file)
        self.log.debug(
            "Step %s: latency_results were loaded from file %s and its result is %s",
            step,
            self.latency_results_file,
            latency_results,
        )
        if latency_results:
            latency_results[step]["step"] = step
            latency_results[step] = calculate_latency(latency_results[step])
            latency_results = analyze_hdr_percentiles(latency_results)
            pathlib.Path(self.latency_results_file).unlink()
            self.log.debug("collected latency values are: %s", latency_results)
            return latency_results
        return {step: {"step": step, "legend": "", "cycles": []}}

    def run_step(self, stress_cmds, step_params, step_duration):
        """
        Run a single stress step with parameters from step_params dict.

        Args:
            stress_cmds: List of stress command templates
            step_params: Dict with step parameters (threads, concurrency, rate, throttle)
            step_duration: Duration for this step
        """
        results = []
        stress_queue = []
        for stress_cmd in stress_cmds:
            params = {"round_robin": True, "stats_aggregate_cmds": False}
            stress_cmd_to_run = stress_cmd

            # Replace placeholders from step_params dict
            if "threads" in step_params:
                stress_cmd_to_run = stress_cmd_to_run.replace("$threads", str(step_params["threads"]))
            if "concurrency" in step_params:
                stress_cmd_to_run = stress_cmd_to_run.replace("$concurrency", str(step_params["concurrency"]))
            if "throttle" in step_params:
                stress_cmd_to_run = stress_cmd_to_run.replace("$throttle", step_params["throttle"])
            if step_duration is not None:
                # For latte, --duration accepts an integer iteration count (number of cycles to run)
                # rather than a time string like cassandra-stress
                stress_cmd_to_run = stress_cmd_to_run.replace("$duration", step_duration)

            params.update({"stress_cmd": stress_cmd_to_run})
            # Run all stress commands
            self.log.debug("RUNNING stress cmd: %s", stress_cmd_to_run)
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            results.extend(self.get_stress_results(queue=stress, store_results=False))
            self.log.debug("One c-s command results: %s", results[-1])
        # NOTE: 'stress_queue' will be used by the 'latency_calculator_decorator' decorator
        return results, stress_queue

    def drop_keyspace(self, keyspace_name):
        self.log.debug(f"Drop keyspace {keyspace_name}")
        with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
            session.execute(f"DROP KEYSPACE IF EXISTS {keyspace_name};")
        self.log.debug("Keyspace '%s' has been dropped", keyspace_name)

    @staticmethod
    def _step_names(step_names, total_counts):
        """
        Helper function to generate names based on throttle_steps and num_threads.
        Example:
            step_names = ["100", "unthrottled", "unthrottled"]
            total_counts = {"unthrottled": 2, "100": 1}
            Result: ["100", "unthrottled_1", "unthrottled_2"]
        """
        step_seen = {}
        result = []
        for name in step_names:
            step_seen[name] = step_seen.get(name, 0) + 1
            if total_counts[name] > 1:
                result.append(f"{name}_{step_seen[name]}")
            else:
                result.append(name)
        return result

    def get_sequential_throttle_steps(self, workload: Workload):
        """
        Returns a list of throttle step names based on throttle_steps and num_threads.
        - If all num_threads are the same, use throttle_step (with count if repeated).
        - If num_threads are unique per step, use '<throttle_step>_<num_threads>_threads'.
          If this combination repeats, append a count.

        throttle_steps are now dicts, so we extract the 'rate' value for naming.
        """
        throttle_steps = workload.throttle_steps
        num_threads = workload.num_threads

        # Extract rate values for step names (throttle_steps are now dicts)
        step_rate_values = [step.get("rate", "unthrottled") for step in throttle_steps]

        if len(set(num_threads)) == 1:
            # All thread counts are the same, only add count for repeated steps
            step_names = step_rate_values
        else:
            # Each step has a unique thread count, use <throttle_step>_<num_threads>_threads
            step_names = [f"{rate}_{threads}_threads" for rate, threads in zip(step_rate_values, num_threads)]

        total_counts = Counter(step_names)

        return self._step_names(step_names, total_counts)

    @staticmethod
    def update_num_threads_for_steps(workload: Workload):
        """
        Ensures that the `num_threads` list in the workload matches the length of `throttle_steps`.
        If only one thread count is provided but multiple throttle steps exist, the single value is repeated
        to match the number of steps.

        Args:
            workload (Workload): The workload namedtuple containing `num_threads` and `throttle_steps`.

        Returns:
            Workload: A new Workload instance with an updated `num_threads` list if needed.
        """
        if len(workload.num_threads) == 1 and len(workload.throttle_steps) > 1:
            workload = replace(workload, num_threads=[workload.num_threads[0]] * len(workload.throttle_steps))
        return workload

    @staticmethod
    def current_throttle(throttle_step_dict, num_loaders, stress_num, stress_cmd):
        """
        Generate throttle parameter from step dict.

        Args:
            throttle_step_dict: Dict with step parameters (must have 'rate' key)
            num_loaders: Number of loader nodes
            stress_num: Number of stress commands per loader
            stress_cmd: Stress command to determine format

        Returns:
            str: Formatted throttle parameter for the stress command
        """
        rate = throttle_step_dict.get("rate", "unthrottled")
        if rate == "unthrottled":
            return ""

        throttle_value = int(int(rate) // (num_loaders * stress_num))
        if is_latte_command(stress_cmd):
            current_throttle = f"--rate={throttle_value}"
        elif stress_cmd.startswith("scylla-bench"):
            current_throttle = f"-max-rate={throttle_value}"
        else:
            # cassandra-stress and cql-cassandra-stress
            current_throttle = f"fixed={throttle_value}/s"

        return current_throttle

    # pylint: disable=too-many-arguments,too-many-locals
    def run_gradual_increase_load(self, workload: Workload, stress_num, num_loaders, test_name):  # noqa: PLR0914
        workload = self.update_num_threads_for_steps(workload=workload)

        self.log_s3_counters("before_warmup")
        stop_periodic_s3_counters = self.start_periodic_s3_counters()
        if self.params.get("perf_restart_node_before_scan"):
            self.measure_restart_with_page_cache("before the scan")
        if self.params.get("perf_scan_before_warmup"):
            self.scan_table_before_warmup(workload)
            self.log_s3_counters("after_scan")

        if workload.cs_cmd_warm_up is not None:
            # Use the maximum thread count for warmup to ensure the cache is warmed up with the highest level of concurrency
            # Build warmup params dict
            max_threads = max(workload.num_threads)
            warmup_params = {"threads": max_threads}
            # If any throttle step has concurrency, use max for warmup
            concurrency_values = [step.get("concurrency") for step in workload.throttle_steps if "concurrency" in step]
            if concurrency_values:
                warmup_params["concurrency"] = max(concurrency_values)
            self.warmup_cache(workload.cs_cmd_warm_up, warmup_params)
            # Wait for 4 minutes after warmup to let for all background processes to finish
            time.sleep(240)
            self.log_s3_counters("after_warmup")

        if minutes := self.params.get("perf_wait_no_compactions_after_warmup_minutes"):
            try:
                self.wait_no_compactions_running(n=minutes, sleep_time=60)
                self.log.info("No compactions running after the warm-up")
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Compactions still running %d minutes after the warm-up: %s", minutes, exc)
            self.log_s3_counters("after_compactions_settled")

        if tables := self.params.get("perf_compact_tables_before_steps"):
            self.compact_tables_before_steps(tables)
            self.log_s3_counters("after_compaction")

        total_summary = {}

        sequential_steps = self.get_sequential_throttle_steps(workload)
        config_before_steps = {int(k): v for k, v in (self.params.get("perf_scylla_config_before_steps") or {}).items()}
        scans_during_steps = {int(k): v for k, v in (self.params.get("perf_scans_during_steps") or {}).items()}
        add_node_during_steps = {int(k): v for k, v in (self.params.get("perf_add_node_during_steps") or {}).items()}
        step_overrides = {int(k): v for k, v in (self.params.get("perf_step_overrides") or {}).items()}
        for step_number, (throttle_step_dict, num_threads, current_throttle_step) in enumerate(
            zip(workload.throttle_steps, workload.num_threads, sequential_steps), start=1
        ):
            if step_number in config_before_steps:
                self.set_scylla_config(config_before_steps[step_number])
            overrides = step_overrides.get(step_number, {})
            stress_cmds = overrides.get("stress_cmds", workload.cs_cmd_tmpl)
            step_duration = overrides.get("duration", workload.step_duration)
            self.prepare_step(current_throttle_step, overrides)
            self.prepare_schema(workload=workload)

            # Build step_params dict from throttle_step_dict and num_threads
            step_params = dict(throttle_step_dict)  # Copy the dict

            # Add threads from num_threads if not already in step dict
            if "threads" not in step_params:
                step_params["threads"] = num_threads

            # Generate throttle parameter from rate
            step_params["throttle"] = self.current_throttle(throttle_step_dict, num_loaders, stress_num, stress_cmds[0])

            self.log.info(
                "Run cs command with rate: %s Kops; threads: %s; step name: %s",
                throttle_step_dict.get("rate", "unthrottled"),
                step_params["threads"],
                current_throttle_step,
            )
            run_step = (
                latency_calculator_decorator(
                    legend=f"Gradual test step {current_throttle_step} op/s", cycle_name=current_throttle_step
                )
            )(self.run_step)
            self.log_s3_counters(f"step_start:{current_throttle_step}")
            scans_thread = self.start_scans_during_step(workload, scans_during_steps.get(step_number, []))
            add_node_thread = self.start_add_node_during_step(add_node_during_steps.get(step_number))
            background_stress = None
            if background_cmd := self.params.get("perf_background_stress_cmd"):
                background_cmd = background_cmd.replace("$duration", step_duration)
                self.log.info("Background stress command during step %s: %s", current_throttle_step, background_cmd)
                background_stress = self.run_stress_thread(
                    stress_cmd=background_cmd, round_robin=True, stats_aggregate_cmds=False
                )
            results, _ = run_step(
                stress_cmds=stress_cmds,
                step_params=step_params,
                step_duration=step_duration,
            )
            if background_stress:
                self.log.info(
                    "Step %s background stress results: %s",
                    current_throttle_step,
                    self.get_stress_results(queue=background_stress, store_results=False),
                )
            if scans_thread:
                scans_thread.join()
            if add_node_thread:
                add_node_thread.join()
            self.log_s3_counters(f"step_end:{current_throttle_step}")
            self.log.debug("All c-s commands results collected and saved in Argus")

            calculate_result = self._calculate_average_max_latency(results)
            # The cassandra-stress summary of the step, also when the latencies from the HDR files and Prometheus
            # are missing (e.g., when the monitor node failed).
            self.log.info("Step %s cassandra-stress results: %s", current_throttle_step, calculate_result)
            summary_result = self.check_latency_during_steps(step=current_throttle_step)
            summary_result[current_throttle_step].update({"ops_rate": calculate_result["op rate"] * num_loaders})
            total_summary.update(summary_result)
            if workload.drop_keyspace:
                self.drop_keyspace(keyspace_name=workload.test_keyspace)
            # We want 3 minutes (180 sec) wait between steps.
            # In case of "mixed" workflow - wait for compactions finished.
            # In case of "read" workflow -  it just will wait for 3 minutes
            if workload.wait_no_compactions:
                if (wait_time := self.wait_no_compactions_running()[0]) < 180:
                    time.sleep(180 - wait_time)
                self.log.info("All compactions are finished, %d s after the step", wait_time)

                # In the test_read performance test, we observed that even without any write operations, compactions were occurring.
                # These compactions are a result of tablet splits and can happen several minutes after the wait_no_compactions function
                # has finished.
                # To address this, we will now verify that no tablet splits or merges are active by checking the system.tablets table.
                # The new condition for system idleness requires the resize_type column to be 'none' for all relevant tablets for a
                # continuous period of three minutes.
                self.wait_for_no_tablets_splits()

        stop_periodic_s3_counters.set()
        self.save_total_summary_in_file(total_summary)
        if self.params.get("perf_restart_node_after_steps"):
            self.measure_restart_with_page_cache("after the steps")
        if self.params.get("perf_kill_node_after_steps"):
            self.measure_restart_with_page_cache("after the steps, killed", kill=True)

    def save_total_summary_in_file(self, total_summary):
        total_summary_json = json.dumps(total_summary, indent=4, separators=(", ", ": "))
        self.log.debug("---------------------------------")
        self.log.debug("Final table with results: \n %s", total_summary_json)
        self.log.debug("---------------------------------")

        filename = f"{self.logdir}/result_gradual_increase.log"
        with open(filename, "w", encoding="utf-8") as res_file:
            res_file.write(total_summary_json)

    def _calculate_average_max_latency(self, results):
        status = defaultdict(float).fromkeys(results[0].keys(), 0.0)
        max_latency = defaultdict(list)

        for result in results:
            for key in status:
                try:
                    status[key] += float(result.get(key, 0.0)) if result.get(key) else 0.0
                    if key in ["latency 95th percentile", "latency 99th percentile"]:
                        max_latency[f"{key} max"].append(float(result.get(key, 0.0)))
                except ValueError:
                    continue
                except TypeError as error:
                    self.log.info("TypeError for key %s with value %s: %s", key, result.get(key), error)
                    continue

        for key in status:
            status[key] = round(status[key] / len(results), 2)

        for key, latency in max_latency.items():
            status[key] = max(latency)

        return status

    # The counters which log_s3_counters() prints: the S3 client's requests and bytes, the object storage page
    # cache's counters, the row cache's hits and misses, the writes, the memory allocated and the memory outside
    # LSA, and the CPU time of each scheduling group. Only these labels are kept (the counters are summed over all
    # the others, e.g. over shards): the scheduling groups of the S3 client and of the CPU time, the page cache's
    # kinds of reads, and the cache sizes of its estimated misses. The object storage clients' connection counters
    # (S3_COUNTERS_PER_SHARD) also keep their shard, to show whether a shard's requests waited for a connection.
    S3_COUNTERS_REGEX = (
        r"^scylla_(s3_total_\w+|object_storage_total_\w+|object_storage_page_cache_\w+|cache_(row|partition)_(hits|misses)"
        r"|(s3|object_storage)_(nr_connections|nr_active_connections|integrated_request_queue_length"
        r"|downloads_starving_on_max_concurrency)"
        r"|database_total_writes|memory_allocated_memory|lsa_non_lsa_used_space_bytes|scheduler_runtime_ms)[{ ]"
    )
    S3_COUNTERS_KEPT_LABELS = ("class", "reads", "reason", "operation", "group", "size")
    S3_COUNTERS_PER_SHARD = re.compile(
        r"^scylla_(s3|object_storage)_(nr_connections|nr_active_connections|integrated_request_queue_length"
        r"|downloads_starving_on_max_concurrency)$"
    )

    def log_s3_counters(self, label):
        """
        If perf_s3_counters_interval is set, log the S3 client's and the caches' counters of every DB node, summed
        over shards, in one line per node: "S3 counters <label> <node> {json}". The counters are read from the
        node's metrics endpoint, not from Prometheus, so that they survive a failure of the monitor node. The
        requests of a phase of the test are the differences between the lines logged at its start and at its end.
        """
        if not self.params.get("perf_s3_counters_interval"):
            return
        for node in self.db_cluster.nodes:
            try:
                result = node.remoter.run(
                    f"curl -s --max-time 30 http://localhost:9180/metrics | grep -E '{self.S3_COUNTERS_REGEX}'",
                    verbose=False,
                    ignore_status=True,
                )
            except Exception as exc:  # noqa: BLE001
                self.log.warning("S3 counters %s %s: failed to read the metrics: %s", label, node.name, exc)
                continue
            totals = defaultdict(float)
            for line in result.stdout.splitlines():
                match = re.match(r"^(\w+)(?:\{(.*)\})? (\S+)$", line)
                if not match:
                    continue
                name, labels, value = match.groups()
                kept = [
                    f"{key}={val}"
                    for key, val in re.findall(r'(\w+)="([^"]*)"', labels or "")
                    if key in self.S3_COUNTERS_KEPT_LABELS
                    or (key == "shard" and self.S3_COUNTERS_PER_SHARD.match(name))
                ]
                totals[name + (f"{{{','.join(kept)}}}" if kept else "")] += float(value)
            # The local disk space of each table of the page cache (system_cache.pagecache, pagecache_hits), which
            # Scylla doesn't export per table for system keyspaces: "disk_bytes{table=<name>}".
            try:
                result = node.remoter.run(
                    "sudo du -s -B1 /var/lib/scylla/data/system_cache/*/ 2>/dev/null",
                    verbose=False,
                    ignore_status=True,
                )
                for line in result.stdout.splitlines():
                    if match := re.match(r"^(\d+)\s+\S*/system_cache/(\w+)-[0-9a-f]+/?$", line):
                        totals[f"disk_bytes{{table={match.group(2)}}}"] += float(match.group(1))
            except Exception as exc:  # noqa: BLE001
                self.log.warning("S3 counters %s %s: failed to read the cache's disk use: %s", label, node.name, exc)
            self.log.info(
                "S3 counters %s %s %s", label, node.name, json.dumps({k: round(v) for k, v in sorted(totals.items())})
            )

    def set_scylla_config(self, options):
        """
        Set live-updatable Scylla options on every DB node, by updating its node-local system.config table, and log
        the value which each node reads back.
        """
        for node in self.db_cluster.nodes:
            with self.db_cluster.cql_connection_patient_exclusive(node) as session:
                for name, value in options.items():
                    session.execute("UPDATE system.config SET value = %s WHERE name = %s", (str(value), name))
                    row = session.execute("SELECT value FROM system.config WHERE name = %s", (name,)).one()
                    self.log.info("Scylla option %s on %s: set %s, now %s", name, node.name, value, row.value if row else None)

    # Cluster config options of the object storage page cache which every node logs when it applies a new value:
    # "The object storage page cache's <option> is <value>".
    LOGGED_CLUSTER_CONFIG = ("object_storage_page_cache_size_in_mb", "object_storage_page_cache_max_remembered_hits")

    # The size limit of each node's object storage page cache which set_cluster_config() set last, in bytes (None: none).
    page_cache_limit = None

    def set_cluster_config(self, options):
        """
        Set Scylla cluster config options with ALTER CLUSTER, which applies them to every node and keeps them across
        restarts. ALTER CLUSTER sets one option per statement. For the options in LOGGED_CLUSTER_CONFIG, wait until
        every DB node logs the new value, so that a value which Scylla doesn't apply fails the test now rather than
        silently running with the default.
        """
        with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
            for name, value in options.items():
                # A YAML true is Python's True: send it as true, as the cluster config documentation does.
                if isinstance(value, bool):
                    value = str(value).lower()
                session.execute(f"ALTER CLUSTER WITH {name} = {value}")
                self.log.info("Cluster config set: %s = %s", name, value)
                if name == "object_storage_page_cache_size_in_mb":
                    self.page_cache_limit = int(value) * 1024 * 1024
        for name, value in options.items():
            if name not in self.LOGGED_CLUSTER_CONFIG:
                continue
            line = f"The object storage page cache's {name} is {value}"
            for node in self.db_cluster.nodes:
                wait.wait_for(
                    func=lambda node=node, line=line: node.remoter.run(
                        f"sudo journalctl -u scylla-server --no-pager | grep -qF \"{line}\"",
                        verbose=False,
                        ignore_status=True,
                    ).ok,
                    step=10,
                    timeout=300,
                    text=f"Waiting for {node.name} to log '{line}'",
                    throw_exc=True,
                )

    def page_cache_bytes(self, node):
        """
        The bytes in the node's object storage page cache (scylla_object_storage_page_cache_bytes, summed over
        shards), or None if the node's metrics can't be read.
        """
        result = node.remoter.run(
            "curl -s --max-time 10 http://localhost:9180/metrics | grep -E '^scylla_object_storage_page_cache_bytes[{ ]'",
            verbose=False,
            ignore_status=True,
        )
        values = [float(line.split()[-1]) for line in result.stdout.splitlines() if line.strip()]
        return sum(values) if values else None

    def prepare_step(self, step_name, overrides):
        """
        Apply the part of perf_step_overrides which comes before the step: set the cluster config options, and wait
        until the DB nodes settle. The S3 counters are logged before and after, so that what the change itself cost
        (e.g., evicting half of the object storage page cache after its limit was lowered) is measured separately
        from the step.
        """
        if not (cluster_config := overrides.get("cluster_config")) and not overrides.get("settle_minutes"):
            return
        self.log_s3_counters(f"prepare_start:{step_name}")
        if cluster_config:
            self.set_cluster_config(cluster_config)
        if minutes := overrides.get("settle_minutes"):
            self.wait_page_cache_settled(step_name, minutes, overrides.get("settle_timeout_minutes", 60))
        self.log_s3_counters(f"prepare_end:{step_name}")

    def wait_page_cache_settled(self, step_name, minutes, timeout_minutes):
        """
        Wait until, for the given number of minutes in a row, no compaction ran and the object storage page cache of
        every DB node was within its limit. One check isn't enough: after the limit is lowered, a compaction which
        frees the space of evicted pages can start a while after the pages were evicted.
        """
        start = time.time()
        settled_since = None
        while time.time() - start < timeout_minutes * 60:
            sizes = {node.name: self.page_cache_bytes(node) for node in self.db_cluster.nodes}
            # A node whose metrics can't be read counts as not settled.
            within_limit = all(
                size is not None and (not self.page_cache_limit or size <= self.page_cache_limit)
                for size in sizes.values()
            )
            try:
                compacting = self.is_compaction_running
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Before step %s: failed to check for compactions: %s", step_name, exc)
                compacting = True
            self.log.info(
                "Before step %s, after %d s: page cache bytes %s, limit %s, compactions running: %s",
                step_name,
                time.time() - start,
                sizes,
                self.page_cache_limit,
                compacting,
            )
            if not within_limit or compacting:
                settled_since = None
            elif settled_since is None:
                settled_since = time.time()
            if settled_since is not None and time.time() - settled_since >= minutes * 60:
                self.log.info("Settled before step %s, after %d s", step_name, settled_since - start)
                return
            time.sleep(30)
        self.log.error("Not settled before step %s after %d minutes, starting it anyway", step_name, timeout_minutes)

    PAGE_CACHE_STARTUP_LOG_REGEX = (
        r"Counted [0-9]+ bytes in [0-9]+ pages of the object storage page cache"
        r"|No clean shutdown of the object storage page cache"
        r"|of the object storage page cache without rows in pagecache_hits"
    )

    def page_cache_startup_log(self, node, since):
        """
        The lines which the object storage page cache's startup logged on the node since the given time: on each
        shard, when it counted its bytes, and, if the node didn't shut down cleanly, that it looks for pages which
        a crash left without their rows, and when it found them.
        """
        result = node.remoter.run(
            f"sudo journalctl -u scylla-server --since @{int(since)} --no-pager -o cat "
            f"| grep -E '{self.PAGE_CACHE_STARTUP_LOG_REGEX}'",
            verbose=False,
            ignore_status=True,
        )
        return result.stdout.splitlines()

    def measure_restart_with_page_cache(self, label, kill=False):
        """
        Restart the first DB node and log how long it takes, with whatever its object storage page cache holds:
        the time to stop Scylla, to start it until it serves CQL, and until the cache's background count of its
        bytes ends. Until that count ends, the cache counts only the pages added since the start (and doesn't
        evict), so the end shows as scylla_object_storage_page_cache_bytes returning to at least 90% of its value
        before the restart; each shard also logs when it counted its bytes. With kill, Scylla is killed with
        SIGKILL instead of stopped, and systemd starts it again: as the shutdown wasn't clean, the cache also
        reads all of its pages, to find those which the crash left without their rows, which each shard logs when
        it ends. A failure is logged, and doesn't fail the test.
        """
        node = self.db_cluster.nodes[0]
        try:
            before = self.page_cache_bytes(node)
            self.log.info(
                "Restart measurement (%s): %s has %s page cache bytes before the restart", label, node.name, before
            )
            start = time.time()
            if kill:
                node.remoter.sudo("pkill -9 -x scylla", ignore_status=True)
                node.wait_db_down(check_interval=2)
                stopped = time.time()
                node.wait_db_up(timeout=3600)
            else:
                node.stop_scylla_server(timeout=1200)
                stopped = time.time()
                node.start_scylla_server(verify_up=False, timeout=1200)
                node.wait_db_up(timeout=3600)
            cql_up = time.time()
            self.log.info(
                "Restart measurement (%s): %s stopped in %d s; serving CQL %d s after the start",
                label, node.name, stopped - start, cql_up - stopped,
            )
            deadline = time.time() + 3600
            count = None
            counted = False
            while time.time() < deadline:
                if not counted:
                    count = self.page_cache_bytes(node)
                    if count is not None and (not before or count >= 0.9 * before):
                        counted = True
                        self.log.info(
                            "Restart measurement (%s): %s counted its page cache (%d bytes) %d s after the start, "
                            "%d s after serving CQL",
                            label, node.name, count, time.time() - stopped, time.time() - cql_up,
                        )
                lines = self.page_cache_startup_log(node, stopped)
                crashed = sum("No clean shutdown" in line for line in lines)
                # The "No clean shutdown" line also mentions "pages without rows in pagecache_hits".
                found = sum("Found" in line and "without rows in pagecache_hits" in line for line in lines)
                if counted and found >= crashed:
                    break
                time.sleep(5)
            else:
                self.log.warning(
                    "Restart measurement (%s): %s's page cache startup didn't end in an hour (bytes %s, before %s)",
                    label, node.name, count, before,
                )
            for line in self.page_cache_startup_log(node, stopped):
                self.log.info("Restart measurement (%s): %s logged: %s", label, node.name, line)
            self.log.info(
                "Restart measurement (%s): %s's page cache startup ended %d s after the start",
                label, node.name, time.time() - stopped,
            )
        except Exception as exc:  # noqa: BLE001
            self.log.error("Restart measurement (%s) failed: %s", label, exc)

    def start_periodic_s3_counters(self):
        """
        Every perf_s3_counters_interval seconds, if it is set, log the S3 counters (see log_s3_counters()), until
        the returned event is set.
        """
        stop = threading.Event()
        if interval := self.params.get("perf_s3_counters_interval"):

            def log_periodically():
                while not stop.wait(interval):
                    self.log_s3_counters("periodic")

            threading.Thread(target=log_periodically, name="s3-counters", daemon=True).start()
        return stop

    def scan_table_before_warmup(self, workload: Workload):
        """
        Read every row of the test table once on every replica, with a parallel SELECT count(*) at CL=ALL. This
        fills the object storage page cache with all of the table's data, in long sequential reads from the object
        store (few requests). A warm-up by random reads instead fetches one small page per request, and misses the
        pages which hold only rarely read keys. The scan doesn't use BYPASS CACHE, whose reads don't populate the
        page cache. It doesn't read the index; the warm-up which follows caches the index pages.
        """
        query = f"SELECT count(*) FROM {workload.test_keyspace}.{workload.test_table} USING TIMEOUT 7200s"
        self.log.info("Scanning the table before the warm-up: %s", query)
        start = time.time()
        try:
            with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
                rows = session.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL), timeout=7300)
                self.log.info("Scan done in %d s: %s rows", time.time() - start, rows.one()[0])
        except Exception as exc:  # noqa: BLE001
            self.log.error("Scan failed after %d s: %s", time.time() - start, exc)

    def start_scans_during_step(self, workload: Workload, scans):
        """
        Start a thread which runs the given full scans of the test table while a step runs, each at its time,
        and return it, or None if there are none. Each scan is a dict: "at", the minutes from the step's start;
        and "bypass_cache", whether the scan uses BYPASS CACHE. A scan is a SELECT count(*) at CL=ALL, so that
        it reads every row on every replica, through the caches unless it uses BYPASS CACHE. Each scan starts
        only when the one before it ended, and logs the S3 counters before and after it, so that its effect on
        the step's reads can be told from the counters which perf_s3_counters_interval logs.
        """
        if not scans:
            return None
        start = time.time()

        def run_scans():
            for number, scan in enumerate(scans, start=1):
                delay = start + 60 * float(scan["at"]) - time.time()
                if delay > 0:
                    time.sleep(delay)
                bypass = " BYPASS CACHE" if scan.get("bypass_cache") else ""
                query = (
                    f"SELECT count(*) FROM {workload.test_keyspace}.{workload.test_table}{bypass} USING TIMEOUT 7200s"
                )
                label = f"scan{number}{'_bypass' if bypass else ''}"
                self.log_s3_counters(f"{label}_start")
                self.log.info("Scan %s during the step, %d s after its start: %s", label, time.time() - start, query)
                scan_start = time.time()
                try:
                    with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
                        rows = session.execute(
                            SimpleStatement(query, consistency_level=ConsistencyLevel.ALL), timeout=7300
                        )
                        self.log.info("Scan %s done in %d s: %s rows", label, time.time() - scan_start, rows.one()[0])
                except Exception as exc:  # noqa: BLE001
                    self.log.error("Scan %s failed after %d s: %s", label, time.time() - scan_start, exc)
                self.log_s3_counters(f"{label}_end")

        thread = threading.Thread(target=run_scans, name="scans-during-step", daemon=True)
        thread.start()
        return thread

    def start_add_node_during_step(self, add_node):
        """
        If add_node is given, start a thread which adds a DB node to the cluster while a step runs, and return it.
        add_node is a dict: "at", the minutes from the step's start. The tablet load balancer, which
        perf_gradual_disable_tablets_balancing may have disabled, is enabled once the node joined, so that it
        moves tablets to the new node - whose object storage page cache starts empty - and the thread logs when
        the migrations end, and the S3 counters at each stage (they then include the new node).
        """
        if not add_node:
            return None
        start = time.time()

        def run_add_node():
            delay = start + 60 * float(add_node["at"]) - time.time()
            if delay > 0:
                time.sleep(delay)
            try:
                self.log.info("Adding a DB node during the step, %d s after its start", time.time() - start)
                new_nodes = self.db_cluster.add_nodes(count=1, enable_auto_bootstrap=True)
                self.monitors.reconfigure_scylla_monitoring()
                self.db_cluster.wait_for_init(node_list=new_nodes)
                self.log.info("Added %s, %d s after the step's start", new_nodes[0].name, time.time() - start)
                self.log_s3_counters("node_added")
                set_tablets_balancing(self.db_cluster.nodes[0], enabled=True)
                wait_no_tablets_migration_running(self.db_cluster.nodes[0])
                self.log.info("Tablet migrations ended %d s after the step's start", time.time() - start)
                self.log_s3_counters("migrations_ended")
            except Exception as exc:  # noqa: BLE001
                self.log.error("Adding a DB node during the step failed: %s", exc)

        thread = threading.Thread(target=run_add_node, name="add-node-during-step", daemon=True)
        thread.start()
        return thread

    def compact_tables_before_steps(self, tables):
        """
        Run a major compaction of each of the given tables (keyspace.table) on every DB node, all nodes in
        parallel, and log how many sstables each node had before and after. For example, compacting
        system_cache.pagecache leaves each shard's object storage page cache in one sstable run, so each lookup in
        the cache reads one of its sstables.
        """
        tables = [tables] if isinstance(tables, str) else tables

        def compact(node):
            for table in tables:
                keyspace, name = table.split(".")
                before = len(node.get_list_of_sstables(keyspace, name, suffix="-Data.db"))
                start = time.time()
                node.run_nodetool("compact", args=f"{keyspace} {name}", timeout=4 * 3600, long_running=True, retry=0)
                after = len(node.get_list_of_sstables(keyspace, name, suffix="-Data.db"))
                self.log.info("Compacted %s on %s in %d s: %d sstables before, %d after",
                              table, node.name, time.time() - start, before, after)

        with ThreadPoolExecutor(max_workers=len(self.db_cluster.nodes)) as executor:
            for future in [executor.submit(compact, node) for node in self.db_cluster.nodes]:
                future.result()

    def warmup_cache(self, stress_cmd_templ, params_dict):
        """
        Warm up cache with stress commands.

        Args:
            stress_cmd_templ: List of stress command templates
            params_dict: Dict with parameters (threads, concurrency, etc.)
        """
        stress_queue = []
        for stress_cmd in stress_cmd_templ:
            params = {"round_robin": True, "stats_aggregate_cmds": False}
            stress_cmd_to_run = stress_cmd

            # Replace placeholders from params_dict
            if "threads" in params_dict:
                stress_cmd_to_run = stress_cmd_to_run.replace("$threads", str(params_dict["threads"]))
            if "concurrency" in params_dict:
                stress_cmd_to_run = stress_cmd_to_run.replace("$concurrency", str(params_dict["concurrency"]))

            params.update({"stress_cmd": stress_cmd_to_run})
            # Run all stress commands
            self.log.debug("RUNNING warm up stress cmd: %s", stress_cmd_to_run)
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            self.get_stress_results(queue=stress, store_results=False)
