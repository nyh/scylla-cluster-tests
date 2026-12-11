import os
import time

from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import SimpleStatement

from performance_regression_gradual_grow_throughput import PerformanceRegressionPredefinedStepsTest


class S3PageCacheHangTest(PerformanceRegressionPredefinedStepsTest):
    """
    Checks whether a read and a compaction which stream more sstables from S3 than their scheduling groups have S3
    connections hang, with configurations/aws/s3-page-cache-connection-hang.yaml (one connection per pool).
    The test logs a "RESULT" line for each, and fails only if something other than a hang goes wrong.
    """

    ROWS_PER_FLUSH = 1000
    VALUE_SIZE = 5000
    FLUSHES = 3
    READ_TIMEOUT = 120
    COMPACTION_TIMEOUT = 300

    def s3_metrics(self, node, label):
        out = node.remoter.run(
            "curl -s localhost:9180/metrics | grep -E "
            "'^scylla_s3_(nr_active_connections|total_read_requests|evicted_downloads)\\{' "
            "| grep -E 'maintenance_compaction|service_levels'",
            ignore_status=True,
        ).stdout
        self.log.info("S3 metrics %s:\n%s", label, out)

    def test_reads_and_compactions_of_more_sstables_than_connections(self):
        node = self.db_cluster.nodes[0]
        self._pre_create_keyspace()
        with self.db_cluster.cql_connection_patient(node) as session:
            for table in ("t_read", "t_compact"):
                session.execute(
                    f"CREATE TABLE IF NOT EXISTS ks.{table} (p int, c int, v blob, PRIMARY KEY (p, c)) "
                    "WITH compression = {'sstable_compression': ''}"
                )
                node.run_nodetool("disableautocompaction", args=f"ks {table}")
            # Each flush writes ~5 MB of incompressible values to partition 0 of each table, so each table has 3
            # sstables of the same partition, each larger than a reader's buffer. Nothing reads them before the
            # read and the compaction below, so their pages are not cached (caching on flush is off by default).
            for flush in range(self.FLUSHES):
                for table in ("t_read", "t_compact"):
                    insert = session.prepare(f"INSERT INTO ks.{table} (p, c, v) VALUES (0, ?, ?)")
                    rows = [
                        (flush * self.ROWS_PER_FLUSH + i, os.urandom(self.VALUE_SIZE))
                        for i in range(self.ROWS_PER_FLUSH)
                    ]
                    execute_concurrent_with_args(session, insert, rows, concurrency=20, raise_on_first_error=True)
                    node.run_nodetool("flush", args=f"ks {table}")
            self.log.info("sstables:\n%s", node.remoter.run("nodetool tablestats ks | grep -E 'Table:|SSTable count'").stdout)
            self.s3_metrics(node, "before the read")

            # A read of the partition in all 3 sstables (sl:default, in the service_levels pool).
            start = time.time()
            try:
                result = session.execute(
                    SimpleStatement("SELECT count(*) FROM ks.t_read WHERE p = 0 BYPASS CACHE"),
                    timeout=self.READ_TIMEOUT,
                )
                self.log.info("RESULT read: finished in %.1f s, %s rows", time.time() - start, result.one()[0])
            except Exception as exc:  # noqa: BLE001
                self.log.info("RESULT read: failed after %.1f s (hang?): %r", time.time() - start, exc)
            self.s3_metrics(node, "after the read")

        # A major compaction of the other table's 3 sstables (maintenance_compaction pool).
        start = time.time()
        try:
            res = node.run_nodetool(
                "compact", args="ks t_compact", timeout=self.COMPACTION_TIMEOUT, ignore_status=True, publish_event=False
            )
            self.log.info(
                "RESULT compaction: nodetool compact returned %s after %.1f s", res.exit_status, time.time() - start
            )
        except Exception as exc:  # noqa: BLE001
            self.log.info("RESULT compaction: not done after %.1f s (hang?): %r", time.time() - start, exc)
        self.log.info("compactionstats:\n%s", node.remoter.run("nodetool compactionstats", ignore_status=True).stdout)
        self.log.info("sstables:\n%s", node.remoter.run("nodetool tablestats ks | grep -E 'Table:|SSTable count'").stdout)
        self.s3_metrics(node, "after the compaction")
