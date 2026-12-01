# Extended MapReduce Framework

**ECE 382N — Distributed Systems**  
**University of Texas at Austin | Fall 2026**

**Project:** Extending MapReduce Framework  
**Team Members:** Franca Lauscher and Vincent Natiello  
**Instructor:** Professor Vijay K. Garg

## 1. Project Overview

This project investigates why the MapReduce programming model handles iterative algorithms poorly, and extends it to support them.

A MapReduce job runs one map phase and one reduce phase over its input. An iterative algorithm such as PageRank or k-means needs one job per iteration, so plain MapReduce starts new workers for every job and sends them all of the input again, including data that never changes between iterations.

We built a MapReduce framework in Python, with the workers as separate processes on one machine, and extended it with the **Iterative MapReduce** pattern:

1. **Long-lived workers:** one set of workers runs every iteration, under a controller that repeats the job until it converges or reaches an iteration limit.
2. **Worker-side caching:** each worker keeps the input that doesn't change between iterations (its part of the graph, or its points), so each iteration sends only what changes (the ranks, or the current centers).

Word Count demonstrates the basic framework. PageRank and k-means evaluate the extension: each runs in three versions (Baseline, Iterative and Cached Iterative), compared on run time, data sent through the master, and scaling from 1 to 16 workers.

## 2. Framework Architecture

The system runs on one machine, with the master and each worker as a separate operating-system process (Python `multiprocessing`).

### Master Process

The master starts the workers and runs each MapReduce job:

1. It splits the input into one contiguous piece per worker and sends each worker a map task.
2. It collects the map output and groups the values by key (the shuffle).
3. It deals the keys out to the workers, one reduce task per worker, and collects the results.

The master also counts every message it sends and receives, and, when asked, their sizes in bytes.

### Worker Processes

Workers run the map and reduce tasks they are sent. Before returning its map output, each worker runs the job's reducer on it as a combiner, so it sends back at most one value per key.

### Communication

Each worker has its own task queue, and all workers send their results back on one shared result queue. Messages are Python dictionaries, pickled by `multiprocessing` on the way through.

### Worker Caching

For iterative jobs, workers can keep data between tasks:

- **Graph cache (PageRank):** the master deals the nodes out to the workers in turn, and each worker keeps the links of its nodes. Each iteration then sends each worker only its nodes' current ranks.
- **Record cache (k-means):** each worker keeps its piece of the input, its points. Each iteration then sends every worker only the current centers.

### Worker Configurations

The experiments use 1, 2, 4, 8 and 16 workers on one machine with 16 logical CPUs.

## 3. Implemented Features

### 3.1 Baseline MapReduce

Follows the programming model of Dean and Ghemawat: user-defined map(k1, v1) → list(k2, v2) and reduce(k2, list(v2)) functions, with the framework handling input splitting, grouping by key and distributing the work. Map and reduce operations are registered by name in `baseline/mapper.py` and `baseline/reducer.py`.

Because every reducer is also run as a combiner, a reducer must give the same result when applied to partial groups of values, and return values in the same form as its inputs.

### 3.2 Iterative MapReduce

`extensions/iterative_mapreduce.py` repeats an iteration until a convergence measure falls below a tolerance or a maximum number of iterations is reached, with the same workers kept alive throughout. Together with the worker caches, this is the extension evaluated in the experiments.

### 3.3 Word Count

Counts the words in `data/input.txt` with one MapReduce job and writes the counts to `data/output.txt`.

### 3.4 PageRank

Three versions, in `algorithms/pagerank.py`:

- **Baseline:** each iteration is an independent MapReduce job with new workers. Each node's links travel through the job with it, so one job's output is the next job's input (following Lin and Dyer, Section 5.3). Between jobs, the master applies the damping factor and shares out the rank held by nodes without outgoing links.
- **Iterative:** the same job every iteration, run by one set of workers under the Iterative MapReduce controller.
- **Cached Iterative:** each worker keeps its part of the graph, so each iteration sends only the ranks, and the job carries no links.

### 3.5 k-means

Three versions with the same structure as PageRank, in `algorithms/kmeans.py`. The mapper assigns each point to its nearest center and emits the point with a count of one; the reducer adds up the points and counts for each center; the master divides to get the new centers. Cached Iterative keeps the points on the workers, so each iteration sends only the current centers.

### 3.6 Message Counting

Every PageRank and k-means run reports the messages that passed through the master in each iteration and, for the cached versions, in the one-time cache setup. With `count_bytes=True`, it also reports their sizes in bytes; this is off by default, because measuring sizes slows a run down. The benchmarks record both.

## 4. Project Structure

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
│   └── iterative_mapreduce.py
│
├── algorithms/
│   ├── __init__.py
│   ├── graph_generator.py
│   ├── kmeans.py
│   └── pagerank.py
│
├── experiments/
│   ├── __init__.py
│   ├── benchmark_kmeans.py
│   ├── benchmark_pagerank.py
│   ├── run_benchmarks.py
│   └── results/
│
├── tests/
│   ├── __init__.py
│   ├── test_kmeans.py
│   ├── test_mapreduce.py
│   └── test_pagerank.py
│
├── data/
│   ├── input.txt
│   └── output.txt
│
├── demo_baseline_pagerank.py
├── demo_iterative_pagerank.py
├── demo_mapreduce.py
├── demo_pagerank.py
├── run.py
├── README.md
└── requirements.txt
```

## 5. Running Demonstrations

Run the demonstration scripts from the project root.

### Master and Workers

```bash
python run.py
```

Starts four workers and checks that each one answers the master.

### Baseline MapReduce

```bash
python demo_mapreduce.py
```

Counts how often each word appears in a short list, with one MapReduce job.

### Word Count

```bash
python -m baseline.word_count
```

Counts the words in `data/input.txt` and writes the result to `data/output.txt`.

### PageRank

```bash
python demo_pagerank.py
python demo_baseline_pagerank.py
python demo_iterative_pagerank.py
```

`demo_pagerank.py` runs a single PageRank iteration on a small sample graph. The other two run the Baseline and Iterative versions to convergence on the same graph.

## 6. Performance Experiments

We evaluated three implementations of each workload, PageRank and k-means:

1. Baseline: a new MapReduce job, with new worker processes, for every iteration
2. Iterative: the same job every iteration, run by one set of workers that stays alive
3. Cached Iterative: like Iterative, but each worker keeps the data that never changes (its part of the graph, or its points), so each iteration sends only the ranks or the current centers

### Experimental Configuration

| Parameter             | PageRank                                    | k-means                                       |
| --------------------- | ------------------------------------------- | --------------------------------------------- |
| Sizes                 | 10, 50, 100, 500, 1,000, 2,000, 4,000 nodes | 10,000 and 100,000 points                     |
| Input                 | Random graph, edge probability 0.08         | Points around 16 random centers, 16 clusters  |
| Worker counts         | 1, 2, 4, 8, 16                              | 1, 2, 4, 8, 16                                |
| Repetitions           | 3                                           | 3                                             |
| Random seed           | 42 plus the size                            | 42 plus the size                              |
| Damping factor        | 0.85                                        | Not used                                      |
| Convergence tolerance | 1e-6 (total rank change)                    | 1e-6 (largest center movement)                |
| Maximum iterations    | 100                                         | 100                                           |
| Timed runs            | 270                                         | 90                                            |
| Machine               | One machine with 16 logical CPUs            | One machine with 16 logical CPUs              |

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

### Scaling Benchmark

```bash
python -m experiments.run_benchmarks \
  --sizes 1000 2000 4000 \
  --workers 1 2 4 8 16 \
  --repeats 3 \
  --output experiments/results/pagerank_scaling
```

### k-means Benchmark

```bash
python -m experiments.run_benchmarks \
  --workload kmeans \
  --sizes 10000 100000 \
  --clusters 16 \
  --workers 1 2 4 8 16 \
  --repeats 3 \
  --output experiments/results/kmeans_scaling
```

Sizes are numbers of points. The points are scattered around 16 random centers, and every variant starts from the same first 16 points.

### Benchmark Output

Each experiment produces two files:

- `pagerank_raw.csv` or `kmeans_raw.csv`: Individual execution measurements, including each run's configuration.
- `pagerank_summary.csv` or `kmeans_summary.csv`: Aggregated performance statistics.

### Performance Metrics

The framework records:

- End-to-end execution time
- Median, minimum and maximum execution time
- Iteration counts
- Convergence status
- Largest difference from Baseline (PageRank ranks or k-means centers)
- Messages and bytes through the master per iteration
- Messages and bytes for the one-time cache setup (Cached Iterative only)

Message sizes come from one extra, untimed run per configuration, because measuring them slows a run down. Per-iteration numbers count each iteration's MapReduce tasks, not worker startup or shutdown.

## 7. Experimental Results

All 360 timed runs (270 PageRank, 90 k-means) completed and converged. In every run, the three implementations of each workload took the same number of iterations and produced the same results: PageRank ranks agreed to within 1e-16, and k-means centers were identical.

Execution times are median end-to-end times over 3 repetitions, including worker startup. Bytes are the total size of all messages through the master in one iteration, in both directions. Baseline and Iterative send the same data, so they share a column.

Timings on this machine shifted by about 20% between days, so compare implementations within one run rather than across runs. All results below come from runs on December 1, 2026.

### PageRank: Median Runtime for Larger Graphs (milliseconds)

| Nodes | Workers | Baseline | Iterative | Cached |
| ----- | ------- | -------- | --------- | ------ |
| 500   | 1       | 582.3    | 197.7     | 138.9  |
| 500   | 2       | 562.0    | 166.4     | 110.3  |
| 500   | 4       | 438.7    | 110.6     | 81.6   |
| 1000  | 1       | 907.4    | 637.8     | 206.0  |
| 1000  | 2       | 601.8    | 330.0     | 157.8  |
| 1000  | 4       | 481.0    | 269.2     | 128.9  |

### PageRank: Median Runtime by Graph Size and Worker Count (milliseconds)

| Nodes | Edges     | Workers | Baseline | Iterative | Cached |
| ----- | --------- | ------- | -------- | --------- | ------ |
| 1000  | 80,285    | 1       | 849.5    | 608.6     | 203.6  |
| 1000  | 80,285    | 2       | 695.2    | 399.0     | 171.2  |
| 1000  | 80,285    | 4       | 449.3    | 237.2     | 127.5  |
| 1000  | 80,285    | 8       | 452.3    | 199.3     | 113.5  |
| 1000  | 80,285    | 16      | 611.3    | 266.7     | 153.9  |
| 2000  | 320,140   | 1       | 2198.2   | 2044.0    | 436.0  |
| 2000  | 320,140   | 2       | 1248.4   | 956.2     | 384.0  |
| 2000  | 320,140   | 4       | 794.0    | 638.3     | 233.4  |
| 2000  | 320,140   | 8       | 747.8    | 570.3     | 208.6  |
| 2000  | 320,140   | 16      | 891.5    | 668.8     | 227.2  |
| 4000  | 1,278,751 | 1       | 8336.5   | 7893.3    | 1500.5 |
| 4000  | 1,278,751 | 2       | 3972.4   | 3863.9    | 891.8  |
| 4000  | 1,278,751 | 4       | 2577.6   | 2457.5    | 543.9  |
| 4000  | 1,278,751 | 8       | 2399.8   | 2021.5    | 505.7  |
| 4000  | 1,278,751 | 16      | 2751.6   | 2496.3    | 555.3  |

### PageRank: Data Through the Master per Iteration (KB)

| Nodes | Workers | Baseline and Iterative | Cached  | Saved | Cached setup (once) |
| ----- | ------- | ---------------------- | ------- | ----- | ------------------- |
| 1000  | 1       | 961.6                  | 54.4    | 94%   | 227.2               |
| 1000  | 2       | 991.6                  | 78.5    | 92%   | 227.4               |
| 1000  | 4       | 1,049.9                | 124.8   | 88%   | 227.8               |
| 1000  | 8       | 1,166.3                | 217.4   | 81%   | 228.6               |
| 1000  | 16      | 1,397.2                | 400.6   | 71%   | 230.1               |
| 2000  | 1       | 3,840.6                | 109.4   | 97%   | 933.7               |
| 2000  | 2       | 3,900.7                | 157.5   | 96%   | 933.9               |
| 2000  | 4       | 4,016.9                | 249.8   | 94%   | 934.3               |
| 2000  | 8       | 4,249.4                | 434.4   | 90%   | 935.0               |
| 2000  | 16      | 4,714.3                | 803.6   | 83%   | 936.5               |
| 4000  | 1       | 15,343.4               | 219.4   | 99%   | 3,783.0             |
| 4000  | 2       | 15,463.6               | 315.6   | 98%   | 3,783.1             |
| 4000  | 4       | 15,695.8               | 499.9   | 97%   | 3,783.5             |
| 4000  | 8       | 16,160.4               | 868.5   | 95%   | 3,784.3             |
| 4000  | 16      | 17,089.4               | 1,605.7 | 91%   | 3,785.8             |

### k-means: Median Runtime (seconds)

The runs took 22 iterations at 10,000 points and 62 at 100,000 points.

| Points  | Workers | Baseline | Iterative | Cached |
| ------- | ------- | -------- | --------- | ------ |
| 10,000  | 1       | 1.51     | 0.65      | 0.50   |
| 10,000  | 2       | 1.24     | 0.48      | 0.33   |
| 10,000  | 4       | 1.16     | 0.38      | 0.22   |
| 10,000  | 8       | 1.28     | 0.26      | 0.15   |
| 10,000  | 16      | 1.86     | 0.27      | 0.19   |
| 100,000 | 1       | 27.45    | 26.22     | 15.01  |
| 100,000 | 2       | 14.65    | 13.83     | 6.89   |
| 100,000 | 4       | 8.48     | 8.33      | 3.21   |
| 100,000 | 8       | 8.01     | 6.54      | 2.01   |
| 100,000 | 16      | 9.30     | 5.89      | 1.51   |

### k-means: Data Through the Master per Iteration (KB)

| Points  | Workers | Baseline and Iterative | Cached | Saved | Cached setup (once) |
| ------- | ------- | ---------------------- | ------ | ----- | ------------------- |
| 10,000  | 1       | 291.9                  | 2.13   | 99.3% | 250                 |
| 10,000  | 2       | 293.5                  | 3.72   | 98.7% | 250                 |
| 10,000  | 4       | 296.5                  | 6.76   | 97.7% | 251                 |
| 10,000  | 8       | 302.6                  | 12.97  | 95.7% | 251                 |
| 10,000  | 16      | 314.9                  | 25.37  | 91.9% | 253                 |
| 100,000 | 1       | 2,971.4                | 2.13   | 99.9% | 2,569               |
| 100,000 | 2       | 2,973.0                | 3.72   | 99.9% | 2,570               |
| 100,000 | 4       | 2,976.1                | 6.90   | 99.8% | 2,570               |
| 100,000 | 8       | 2,982.3                | 13.24  | 99.6% | 2,571               |
| 100,000 | 16      | 2,994.8                | 25.89  | 99.1% | 2,572               |

### Observations

- Baseline was the slowest in every configuration of both workloads. Starting new worker processes for every iteration costs 0.6–1.0 seconds per run on the small PageRank graphs (10–100 nodes), where Iterative and Cached Iterative finish in 54–77 ms.
- Caching the graph removed 71–99% of PageRank's per-iteration traffic, more on larger graphs. The one-time setup costs about a quarter of one uncached iteration (3.8 MB against 15.3 MB at 4,000 nodes).
- Cached Iterative PageRank was 1.4–3.1 times faster than Iterative at 500–1,000 nodes, 2.5–4.7 times at 2,000 nodes and 4.0–5.3 times at 4,000 nodes.
- On the largest graphs, PageRank's Baseline and Iterative came close (8.3 and 7.9 seconds at 4,000 nodes on one worker), because resending the graph every iteration outweighs worker startup.
- More workers helped PageRank up to 8 workers: at 4,000 nodes, 8 workers were 3.0–3.9 times faster than 1, and at 1,000 nodes 1.8–3.1 times. 16 workers were slower than 8 for every PageRank size and implementation.
- As workers were added, Cached Iterative's PageRank traffic grew (from 219 KB to 1.6 MB per iteration at 4,000 nodes). Each worker's combiner can only merge its own map output, so more workers send more partial sums through the master.
- Caching the points removed 92–99.9% of k-means' per-iteration traffic. Only the 16 centers go out, and one partial sum per cluster comes back from each worker: 2–26 KB per iteration instead of 0.3–3.0 MB. The setup costs a little less than one uncached iteration.
- k-means gained much more from additional workers than PageRank, because each point needs real computation (its distance to all 16 centers) for little data. At 100,000 points, Cached Iterative was 9.9 times faster on 16 workers than on 1, and Iterative 4.5 times.
- Cached Iterative's advantage over Iterative in k-means grew with the number of workers, from 1.7 times on 1 worker to 3.9 times on 16 at 100,000 points: as the computation is spread out, resending the points becomes the largest remaining cost.
- Baseline k-means was fastest at 8 workers for 100,000 points and at 4 for 10,000; with more workers, starting them for every iteration (62 or 22 times) outweighed the gain.
- The two k-means sizes converged in different numbers of iterations (22 and 62) because each starts from its own first 16 points, so compare implementations within a size rather than run times across sizes.

Overall, keeping static data on the workers gave the largest and most consistent improvement in both workloads, cutting the data through the master by 71–99.9% per iteration. How much additional workers helped depended on how much computation each byte carries: k-means kept speeding up through 16 workers at 100,000 points, while PageRank stopped improving at about 8. Because k-means still improved at 16 workers, the machine's 16 CPUs are unlikely to be PageRank's limit; the master, which handles all intermediate data, is the more likely bottleneck.

## 8. Limitations

- The framework runs on one machine with 16 logical CPUs, not a cluster: the workers are processes, not separate computers.
- All intermediate data passes through the master. Map output goes back to the master, which groups it and sends it on to the reducers. In the original MapReduce, the master holds only task state and the locations of intermediate files (Dean and Ghemawat, Section 3.2).
- Data stays in memory. Nothing is written to disk or a distributed file system between jobs, so the Baseline versions don't pay the disk costs a real chain of MapReduce jobs would.
- Failed tasks are reported as errors, not re-run on another worker.
- Every reducer is also used as a combiner, so reducers must give the same result on partial groups of values.
- The inputs are synthetic: random graphs, and points scattered around random centers.
- Timings vary between runs and between days, by about 20% on this machine.
- The implementation is intended for academic evaluation rather than production-scale distributed computing.

## 9. References

Dean, J., and Ghemawat, S. (2004). _MapReduce: Simplified Data Processing on Large Clusters._ Proceedings of OSDI.

Lin, J., and Dyer, C. (2010). _Data-Intensive Text Processing with MapReduce._ Morgan & Claypool.

Additional research references are included in the accompanying term paper.
