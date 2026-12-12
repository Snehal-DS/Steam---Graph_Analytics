# Spark runtime observations — Stage A v3

- Spark 4.2.0, Windows 11, local[2], 4 GB driver memory, 8 shuffle partitions, adaptive execution enabled.
- Spark's console output included repeated `TaskMemoryManager` warnings during the validation and test metric stages. The observed errors included `java.lang.OutOfMemoryError: Java heap space` while trying to allocate approximately 64–128 MiB pages.
- Spark continued through the affected stages and the process exited with code 0. The final run report is `run_report.json` with status `COMPLETED`; all requested results and Parquet outputs were written and schema/count checks passed.
- The approved Spark settings were not changed during execution. The memory warnings are a runtime limitation to disclose; timings are for this local execution only.
- `execution.log` contains the application-level stage log. Spark progress and the JVM allocation warnings were emitted on the launcher's console stream.
