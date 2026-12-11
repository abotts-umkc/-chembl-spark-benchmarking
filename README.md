# ChEMBL Spark Join Strategy Benchmarking

### Evaluating Apache Spark SQL Join Performance Across Workload Sizes, Projection Widths, and Cluster Configurations

**University of Missouri–Kansas City**  
**COMP-SCI 5540 — Principles of Big Data Management**  
**Graduate Research Project | Fall 2026**

**Researchers**
- Abigail Botts
- Matthew Hernandez

---

## 1. Project Overview

This project investigates how different Apache Spark SQL join strategies affect execution performance when processing large-scale biomedical datasets. Using ChEMBL 37, a relational database of chemical compounds, biological targets, assays, and bioactivity measurements, we developed a PySpark benchmarking framework to evaluate join execution under varying workload sizes and cluster configurations.

The study compares three execution strategies:

1. **Spark Default Optimizer** — Allows Spark to independently select physical join operations.
2. **Explicit Broadcast Join** — Uses a broadcast hint for the documents table to influence join execution.
3. **Shuffle Hash Join** — Uses a shuffle hash join hint to evaluate an alternative physical execution strategy.

Experiments were conducted in single-node and two-node environments on the Hellbender high-performance computing cluster.

Performance was evaluated using execution time, Spark physical execution plans, memory and disk spill metrics, and trial-to-trial variability.

**Research Objective**

Determine when explicitly influencing Spark's join selection improves execution performance over the default optimizer, particularly as dataset size and projected record width increase.

---

## 2. Dataset and Data Preparation

### ChEMBL 37

The experiments use ChEMBL 37, a publicly available biomedical database containing interconnected information about molecular compounds, biological assays, targets, and bioactivity measurements.

The original dataset was distributed as a SQLite database containing approximately **28.39 GiB of data across 71 tables**.

Seven relational tables were selected for the benchmarking workload:

| Table | Purpose |
|---|---|
| `activities` | Bioactivity observations |
| `assays` | Experimental assay metadata |
| `molecule_dictionary` | Compound identification |
| `target_dictionary` | Biological target information |
| `compound_structures` | Chemical structure representations |
| `compound_properties` | Molecular properties |
| `docs` | Supporting document metadata |

### Data Extraction and Transformation

The original SQLite database was unsuitable for direct distributed benchmarking at the desired scale. A preprocessing pipeline was therefore developed to extract the selected relational tables and convert the data into Apache Parquet.

The preparation process involved:

1. Profiling the SQLite database and identifying tables relevant to the selected join query.
2. Extracting the required relational data into intermediate files.
3. Converting the extracted data into Snappy-compressed Parquet.
4. Compacting the intermediate data to reduce file fragmentation.
5. Validating data integrity and join-key relationships.
6. Generating deterministic workload samples for benchmarking.

The initial extraction produced 3,538 staging files, which were compacted into 125 validated Parquet files totaling approximately **3.29 GiB**.

### Workload Sampling

Three activity-table sample sizes were used:

| Workload | Activity Records |
|---|---:|
| 10% | 2,453,709 |
| 50% | 12,257,565 |
| 100% | 24,527,044 |

The same deterministic samples were reused across join strategies to support consistent comparisons.

All data extraction, compaction, and validation operations were completed outside the measured benchmark execution interval.

---

## 3. Experimental Design

### Join Query

The benchmarking query joins the activity records with six additional ChEMBL tables.

Inner joins connect the primary activity data to the assay, molecule, and biological target metadata.

Left joins incorporate chemical structures, molecular properties, and supporting documentation.

This design preserves the core relational query while introducing realistic differences in projected record width.

### Projection Width

Two output projections were evaluated:

| Projection | Output Columns | Description |
|---|---:|---|
| Narrow | 19 | Selected identifiers and attributes |
| Wide | 127 | Expanded descriptive, chemical, and metadata fields |

The wide projection includes additional descriptive fields and chemical representations, increasing the volume of data processed during execution.

### Workload Matrix

Six workloads were evaluated:

| Workload | Dataset Fraction | Projection |
|---|---:|---|
| N10 | 10% | Narrow |
| N50 | 50% | Narrow |
| N100 | 100% | Narrow |
| W10 | 10% | Wide |
| W50 | 50% | Wide |
| W100 | 100% | Wide |

Each workload was evaluated using the applicable join strategies under both single-node and two-node execution configurations.

### Experimental Execution

The study included two rounds of measured benchmarking:

- **Original experiment:** 120 measured executions comparing Default and Broadcast strategies.
- **Expanded experiment:** 180 additional measured executions incorporating Shuffle Hash and repeating the three-strategy comparisons.

**Total: 300 measured executions.**

The expanded experiment used five measured trials per workload, strategy, and node configuration.

Benchmark results include per-trial execution times, aggregate measurements, Spark execution plans, and task-level performance metrics.

---

## 4. Join Strategies

### Default Spark Execution

The Default strategy allows Spark's query optimizer to select physical join operations based on the available statistics and execution environment.

This serves as the baseline against which explicitly hinted strategies are compared.

### Broadcast Join

The Broadcast strategy explicitly hints Spark to broadcast the ChEMBL documents table.

Broadcast joins can reduce the need for distributed data exchange when the broadcast relation is suitable for replication across executors.

However, an explicit broadcast hint does not necessarily improve performance if Spark already chooses an equivalent physical operation.

### Shuffle Hash Join

The Shuffle Hash strategy explicitly influences join selection toward a shuffled hash join.

This introduces an alternative execution path that can be beneficial under certain data distributions and memory conditions, but may also produce additional overhead.

### Adaptive Query Execution

The experiments also examined Spark's adaptive execution behavior by inspecting saved physical execution plans.

Physical plan analysis was used to distinguish between requested join strategies and the operations Spark actually executed.

This distinction is important because join hints, planner decisions, and runtime adaptations can lead to different performance characteristics.

---

## 5. Results and Findings

### Runtime Performance

The expanded experiment demonstrated that join performance depended strongly on workload characteristics.

For narrow projections, Default and Broadcast generally produced similar execution times.

Physical plan inspection revealed that Spark's Default strategy was already broadcasting the documents table in the examined narrow workloads.

Consequently, explicitly applying a Broadcast hint often introduced little meaningful change to the execution plan.

For wider workloads, Broadcast showed more substantial runtime improvements, particularly in the two-node configuration.

### Broadcast Performance Improvements

In the expanded two-node experiment, Broadcast achieved the following runtime improvements relative to Default:

| Workload | Runtime Improvement |
|---|---:|
| W10 | Approximately 16.0% |
| W50 | Approximately 20.5% |
| W100 | Approximately 16.2% |

These findings suggest that explicit join selection can improve performance for particular wide-data workloads, even when the default optimizer performs effectively on smaller projections.

### Shuffle Hash Performance

Shuffle Hash generally performed worse than Default and Broadcast.

For example, the N50 workload exhibited approximately **71% slower execution** under Shuffle Hash in the reported comparison.

This finding illustrates that choosing an alternative join strategy does not automatically translate into improved execution efficiency.

### Memory and Disk Spill

An important finding involved Spark's spill behavior.

Spill occurs when intermediate execution data cannot be retained entirely in available task memory, requiring Spark to spill data during processing.

In both the original and expanded experiments, Default exhibited a recurring spill pattern:

- **Single-node:** Spill appeared at W100.
- **Two-node:** Spill appeared at W50 and W100.

The original single-node W100 Default workload reported approximately 10.87 GB of cumulative memory spill.

The expanded experiment reported approximately 10.74 GB for the corresponding workload.

Broadcast and Shuffle Hash reported zero spill in the expanded measurements.

These values represent cumulative Spark task-level metrics rather than instantaneous physical memory consumption.

Importantly, Shuffle Hash demonstrated that eliminating spill alone does not guarantee improved end-to-end runtime.

---

## 6. Key Conclusions

The results support several conclusions about Spark SQL join optimization.

**1. No join strategy was universally optimal.**

Performance varied with projection width, dataset size, and execution configuration.

**2. Spark's Default optimizer often performed effectively for narrow workloads.**

Explicitly broadcasting a relation that Spark already broadcasts may offer little additional benefit.

**3. Wide workloads benefited more noticeably from explicit Broadcast execution.**

The expanded two-node experiment showed approximately 16–20% runtime improvements in the tested wide workloads.

**4. Eliminating spill does not guarantee faster execution.**

Shuffle Hash avoided reported spill in the expanded experiment but frequently incurred greater execution time.

**5. Physical execution plans are essential when evaluating join optimization.**

The intended strategy should be compared with Spark's actual physical execution plan before attributing performance changes to a particular optimization.

**Overall Recommendation**

Inspect the physical execution plan, understand workload characteristics, and evaluate explicit join hints empirically rather than assuming a particular join algorithm will always perform best.

---

## 7. Repository Structure

```text
chembl_project/
├── scripts/
│   ├── benchmark_joins.py
│   ├── benchmark_joins_shuffle_hash.py
│   ├── export_parquet.py
│   ├── export_expanded.py
│   ├── compact_expanded.py
│   ├── extract_trial_metrics.py
│   └── additional validation and utility scripts
│
├── tests/
│   ├── narrow/
│   ├── narrow_abigail/
│   └── wide/
│
├── results/
│   ├── benchmark_narrow_abigail/
│   ├── benchmark_wide_abigail/
│   ├── benchmark_two_node_abigail/
│   ├── benchmark_shuffle_hash_single_node/
│   └── additional benchmark outputs
│
├── README_SINGLE_NODE.txt
├── README.md
└── .gitignore
```

The repository includes benchmark implementations, workload launchers, correctness checks, execution plans, individual trial results, and summary metrics.

Large source datasets, generated Parquet files, and local Python environments are excluded from version control.

---

## 8. Technology Stack

| Technology | Application |
|---|---|
| Python | Data processing and benchmark orchestration |
| PySpark | Distributed data processing |
| Apache Spark SQL | Relational query execution and join optimization |
| Apache Parquet | Columnar dataset storage |
| Snappy | Parquet compression |
| SQLite | Original ChEMBL database format |
| Linux | Experiment execution environment |
| Hellbender HPC Cluster | Single-node and distributed benchmarking |
| Git and GitHub | Source control and project documentation |

---

## 9. Reproducibility

The repository provides the scripts and supporting outputs used to construct and evaluate the benchmark workloads.

The general experimental workflow is:

1. Obtain the ChEMBL 37 SQLite dataset from the official ChEMBL distribution.
2. Extract and preprocess the required relational tables.
3. Convert the selected data into compressed Parquet.
4. Validate the prepared datasets and join results.
5. Configure an appropriate Apache Spark execution environment.
6. Execute the workload launchers for the narrow and wide projections.
7. Run the applicable Default, Broadcast, and Shuffle Hash benchmarks.
8. Analyze the generated execution plans, trial metrics, and runtime results.

Relevant scripts include:

- `scripts/export_parquet.py`
- `scripts/export_expanded.py`
- `scripts/compact_expanded.py`
- `scripts/benchmark_joins.py`
- `scripts/benchmark_joins_shuffle_hash.py`
- `scripts/extract_trial_metrics.py`

The `tests/` directory contains workload-specific shell launchers.

Exact execution parameters, Spark dependency versions, cluster resource allocations, and environment-specific paths should be checked against the supplied scripts before reproducing the experiment on a different system.

The repository preserves the experimental code and results but does not distribute the ChEMBL dataset or a preconfigured HPC environment.

---

## 10. Limitations and Future Research

The study was conducted within a specific HPC environment using a defined relational workload and a limited set of cluster configurations.

Results should not be interpreted as universal performance rankings for Spark join algorithms.

Potential extensions include:

- Evaluating additional worker-node configurations.
- Testing alternative executor memory allocations.
- Comparing different shuffle partition counts.
- Examining optimizer behavior under different table statistics.
- Investigating whether changes in adaptive execution settings alter the physical join plans.
- Evaluating additional biomedical datasets with different data distributions and join cardinalities.

These extensions could help determine how broadly the observed behavior generalizes across Spark environments.

---

## 11. Research Team and Acknowledgments

**Abigail Botts and Matthew Hernandez**  
University of Missouri–Kansas City  
Department of Computer Science

Developed as a graduate course research project for COMP-SCI 5540, Principles of Big Data Management, Fall 2026.

The research utilized the ChEMBL database and computational resources provided through the Hellbender HPC environment.

### References

- ChEMBL Database — https://www.ebi.ac.uk/chembl/
- ChEMBL Download Portal — https://chembl.gitbook.io/chembl-interface-documentation/downloads
- Apache Spark Documentation — https://spark.apache.org/docs/latest/
- Apache Spark SQL Performance Tuning — https://spark.apache.org/docs/latest/sql-performance-tuning.html

---

**Project Status:** Completed experimental benchmarking, Fall 2026.
