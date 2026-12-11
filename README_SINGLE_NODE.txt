ChEMBL 37 - SINGLE-NODE OFFICIAL LAUNCHERS

Unzip this archive INSIDE ~/chembl_project/ to create tests/narrow/ and tests/wide/.
These are launch instructions only, not results or duplicate benchmark logic.

One per command, in separate sessions if desired:
  bash ~/chembl_project/tests/narrow/run_N10.sh
  bash ~/chembl_project/tests/narrow/run_N50.sh
  bash ~/chembl_project/tests/narrow/run_N100.sh

Abigail:
  bash ~/chembl_project/tests/wide/run_W10.sh
  bash ~/chembl_project/tests/wide/run_W50.sh
  bash ~/chembl_project/tests/wide/run_W100.sh

Prerequisites: Spark 3.3.1 module loaded; seven shared Parquet tables readable; BOTH exact checksummed Python scripts present in each user's ~/chembl_project/scripts/ folder.
Outputs go to $HOME/chembl_project/results/benchmark_narrow_matt or benchmark_wide_abigail.
The scripts only run on one node (local[8]). Do not use them unchanged for a two-node test.
Each launcher runs 1 excluded warmup and 5 measured repetitions PER strategy (10 measured per size).
Extraction command AFTER a run ends, where the output prints its evidence directory:
  python3 ~/chembl_project/scripts/extract_trial_metrics.py "<evidence-directory>"
Inspect trials.csv and trial_metrics.csv before proceeding to next size.
