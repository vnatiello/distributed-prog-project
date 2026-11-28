# Extended MapReduce Framework

**ECE 382N — Distributed Systems**  
**University of Texas at Austin | Fall 2026**

**Project:** Extending MapReduce Framework  
**Team Members:** Franca Lauscher and Vincent Natiello  
**Instructor:** Professor Vijay K. Garg

## 1. Project Overview

This project investigates limitations of the traditional MapReduce programming model when executing iterative distributed algorithms.

Traditional MapReduce is effective for independent map and reduce computations. However, iterative algorithms may require repeated execution, data processing, and communication between computational stages.

To investigate these limitations, we developed an extended MapReduce framework using Python multiprocessing.

The framework implements two distributed programming extensions:

1. **Iterative MapReduce:** Supports repeated computation with convergence detection.
2. **All-Reduce:** Supports collective aggregation and distribution of results across workers.

We use Word Count and PageRank to demonstrate framework functionality and evaluate the performance of the extensions.

## 2. Project Objectives

- Build a master-worker MapReduce framework.
- Implement map, shuffle, and reduce operations.
- Implement Word Count.
- Implement baseline PageRank.
- Support iterative MapReduce execution.
- Implement worker-side graph caching.
- Implement All-Reduce aggregation.
- Integrate iterative computation and All-Reduce into PageRank.
- Evaluate correctness, convergence, execution time, and scalability.

## 3. Framework Architecture

The system uses a single-machine multiprocessing architecture.

### Master Process

The master coordinates worker processes, distributes computational tasks, collects results, and manages execution.

### Worker Processes

Workers execute assigned tasks and communicate results with the master.

### Communication

The framework uses Python multiprocessing communication mechanisms.

### Graph Caching

Worker-side graph caching allows graph data to be reused across iterations.

### Worker Configurations

The framework was evaluated using:

- 1 worker
- 2 workers
- 4 workers

Although workers execute as independent operating-system processes, all experiments run on a single physical machine.

## 4. Implemented Features

### 4.1 Baseline MapReduce

Implements the fundamental MapReduce programming model, including mapping, shuffling, and reducing.

### 4.2 Word Count

Counts word occurrences using MapReduce operations.

### 4.3 Baseline PageRank

Computes graph node rankings using repeated MapReduce operations.

### 4.4 Iterative MapReduce

Introduces repeated computation with iteration tracking, convergence detection, and maximum-iteration limits.

### 4.5 Cached Iterative PageRank

Uses worker-side graph caching to reduce repeated graph-data processing.

### 4.6 All-Reduce

Implements collective aggregation and distribution of aggregated results among participating workers.

### 4.7 Integrated PageRank

Combines iterative execution and All-Reduce operations for PageRank computation.

## 5. Project Structure

```text
extended-mapreduce-framework/
├── framework/
│   ├── __init__.py
│   ├── communication.py
│   ├── graph_cache.py
│   ├── master.py
│   └── worker.py
│
├── baseline/
│   ├── __init__.py
│   ├── mapper.py
│   ├── reducer.py
│   └── word_count.py
│
├── extensions/
│   ├── __init__.py
│   ├── all_reduce.py
│   └── iterative_mapreduce.py
│
├── algorithms/
│   ├── __init__.py
│   ├── graph_generator.py
│   ├── integrated_pagerank.py
│   └── pagerank.py
│
├── experiments/
│   ├── __init__.py
│   ├── benchmark_cached_pagerank.py
│   ├── benchmark_pagerank.py
│   ├── compare_pagerank.py
│   ├── run_benchmarks.py
│   └── results/
│
├── tests/
│   ├── __init__.py
│   ├── test_all_reduce.py
│   ├── test_benchmark_pagerank.py
│   ├── test_cached_iterative_pagerank.py
│   ├── test_cached_pagerank.py
│   ├── test_graph_cache.py
│   ├── test_graph_cache_protocol.py
│   ├── test_graph_generator.py
│   ├── test_integrated_pagerank.py
│   ├── test_iterative_mapreduce.py
│   ├── test_mapreduce.py
│   ├── test_master_graph_cache.py
│   ├── test_master_worker.py
│   ├── test_pagerank.py
│   ├── test_pagerank_comparison.py
│   ├── test_word_count.py
│   └── test_worker_graph_cache.py
│
├── demo_all_reduce.py
├── demo_baseline_pagerank.py
├── demo_compare_pagerank.py
├── demo_integrated_pagerank.py
├── demo_iterative_pagerank.py
├── demo_mapreduce.py
├── demo_pagerank.py
├── run.py
├── README.md
└── requirements.txt
```

## 6. System Requirements

- Python 3.12
- Linux or Windows Subsystem for Linux (WSL)
- Python virtual environment (recommended)

No third-party Python dependencies are required.

## 7. Installation

Clone the repository:

```bash
git clone <repository-url>
cd extended-mapreduce-framework
```

Replace `<repository-url>` with the actual Git repository URL.

Create a virtual environment:

```bash
python3 -m venv .venv
```

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

The requirements file contains no third-party dependencies.

## 8. Running Demonstrations

Run the demonstration scripts from the project root.

### Baseline MapReduce

```bash
python demo_mapreduce.py
```

### Baseline PageRank

```bash
python demo_baseline_pagerank.py
```

### Iterative PageRank

```bash
python demo_iterative_pagerank.py
```

### All-Reduce

```bash
python demo_all_reduce.py
```

### Integrated PageRank

```bash
python demo_integrated_pagerank.py
```

### PageRank Comparison

```bash
python demo_compare_pagerank.py
```

Additional demonstrations are available in `demo_pagerank.py`.

## 9. Automated Testing

The project uses Python's built-in `unittest` framework.

Run the complete test suite from the project root:

```bash
python -m unittest discover -s tests -v
```

### Verified Test Results

```text
Ran 197 tests in 3.437s

OK
```

The tests cover:

- Master-worker communication
- Map and reduce operations
- Word Count
- Graph generation
- PageRank initialization and convergence
- Iterative execution
- Graph caching
- All-Reduce aggregation
- Integrated PageRank
- Benchmark functionality
- Edge cases and parameter validation

All 197 tests passed during the final verification.

## 10. Performance Experiments

We evaluated four PageRank implementations:

1. Baseline
2. Iterative
3. Cached Iterative
4. Integrated (Iterative + All-Reduce)

### Experimental Configuration

| Parameter                    | Value                   |
| ---------------------------- | ----------------------- |
| Graph sizes                  | 10, 50, 100, 500, 1,000 |
| Worker counts                | 1, 2, 4                 |
| Repetitions                  | 3                       |
| Edge probability             | 0.08                    |
| Random seed                  | 42                      |
| Damping factor               | 0.85                    |
| Convergence tolerance        | 1e-6                    |
| Maximum iterations           | 100                     |
| Total primary benchmark runs | 180                     |

### Small-Graph Benchmark

```bash
python -m experiments.run_benchmarks \
  --sizes 10 50 100 \
  --workers 1 2 4 \
  --repeats 3 \
  --output experiments/results/pagerank_benchmark
```

### Large-Graph Benchmark

```bash
python -m experiments.run_benchmarks \
  --sizes 500 1000 \
  --workers 1 2 4 \
  --repeats 3 \
  --output experiments/results/pagerank_large_graphs
```

### Benchmark Output

Each experiment produces four files:

- `pagerank_raw.csv`: Individual execution measurements.
- `pagerank_summary.csv`: Aggregated performance statistics.
- `pagerank_speedups.csv`: Relative speedups compared with baseline.
- `pagerank_environment.json`: Environment and benchmark configuration.

### Performance Metrics

The framework records:

- End-to-end execution time
- Mean and median execution time
- Runtime standard deviation
- Minimum and maximum execution time
- Iteration counts
- Convergence status
- Rank differences
- All-Reduce operation counts

### Speedup Calculation

Speedup is calculated as:

```text
Speedup = Baseline Mean Runtime / Extension Mean Runtime
```

Each comparison uses the same graph size and worker count.

A speedup greater than 1 indicates that the extension is faster than baseline.

## 11. Experimental Results

All 180 primary benchmark executions completed successfully and reported convergence.

### Mean Runtime for Larger Graphs

Execution times are shown in milliseconds.

| Nodes | Workers | Baseline | Iterative | Cached | Integrated |
| ----- | ------- | -------- | --------- | ------ | ---------- |
| 500   | 1       | 141.13   | 130.29    | 137.21 | 133.63     |
| 500   | 2       | 162.82   | 162.21    | 171.04 | 174.25     |
| 500   | 4       | 214.85   | 199.54    | 203.37 | 217.44     |
| 1000  | 1       | 278.13   | 291.94    | 264.82 | 266.98     |
| 1000  | 2       | 360.38   | 343.08    | 336.45 | 357.97     |
| 1000  | 4       | 411.75   | 394.02    | 406.15 | 421.59     |

### Observations

- Iterative MapReduce frequently outperformed baseline MapReduce.
- Cached iterative execution provided improvements in several configurations.
- Integrated PageRank was competitive for some larger workloads.
- Additional workers did not consistently improve execution time.
- Process startup, communication, and synchronization overhead affected performance.

These results demonstrate that adding distributed programming patterns can improve functionality without guaranteeing better runtime performance for every workload.

## 12. Limitations

- The framework uses multiprocessing on one machine rather than a multi-node cluster.
- Performance is affected by process startup and communication overhead.
- The experiments use synthetic graphs.
- Results depend on graph structure and hardware.
- The implementation is intended for academic evaluation rather than production-scale distributed computing.

## 13. References

Dean, J., and Ghemawat, S. (2004). _MapReduce: Simplified Data Processing on Large Clusters._ Proceedings of OSDI.

Additional research references are included in the accompanying term paper.

## 14. Contributors

**Franca Lauscher**  
**Vincent Natiello**

ECE 382N — Distributed Systems  
The University of Texas at Austin  
Fall 2026
