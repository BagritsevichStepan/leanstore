#include "benchmark/ycsb/config.h"

DEFINE_bool(ycsb_benchmark_fstat, false, "Whether to use normal key-value benchmark or to use fstat() scan");
DEFINE_bool(ycsb_random_payload, false, "Whether to use random payload for YCSB");
DEFINE_uint32(ycsb_record_count, 100000, "Number of initial records");
DEFINE_double(ycsb_zipf_theta, 0, "The zipfian dist's theta parameter");
DEFINE_uint32(ycsb_read_ratio, 100, "Read ratio");
DEFINE_uint32(ycsb_scan_count, 0, "If set (>0), read txns scan this many records instead of a point read");
DEFINE_bool(ycsb_workload_e, false,
            "YCSB-E: read operations scan 1 to ycsb_scan_count records, the other operations insert a new record");
DEFINE_uint32(ycsb_ops_per_txn, 1, "Number of operations (read or update, each by ycsb_read_ratio) per transaction");
DEFINE_uint64(ycsb_exec_seconds, 20, "Execution time");
DEFINE_uint64(ycsb_payload_size, 120,
              "Size of key-value payload. Only support 120 bytes (default), 4KB, 100KB, and 10MB");
DEFINE_uint64(ycsb_max_payload_size, 10485760, "Maximum size of payload in case FLAGS_ycsb_random_payload==true");