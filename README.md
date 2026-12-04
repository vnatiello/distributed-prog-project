# Extended MapReduce Framework

**ECE 382N - Distributed Systems**  
**University of Texas at Austin | Fall 2026**

**Project:** Extending MapReduce Framework  
**Team Members:** Franca Lauscher and Vincent Natiello  
**Instructor:** Professor Vijay K. Garg

## Architecture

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

## Implemented Features

### Traditional MapReduce

Follows the programming model of Dean and Ghemawat: user-defined map(k1, v1) -> list(k2, v2) and reduce(k2, list(v2)) functions, with the framework handling input splitting, grouping by key and distributing the work. Map and reduce operations are registered by name in `operations/mapper.py` and `operations/reducer.py`.

Because every reducer is also run as a combiner, a reducer must give the same result when applied to partial groups of values, and return values in the same form as its inputs.

### Iterative MapReduce

`extensions/iterative_mapreduce.py` repeats an iteration until a convergence measure falls below a tolerance or a maximum number of iterations is reached, with the same workers kept alive throughout. Together with the worker caches, this is the extension evaluated in the experiments.

### Word Count

Counts the words in `data/input.txt` with one MapReduce job and writes the counts to `data/output.txt`.

### PageRank

- **Baseline:** each iteration is an independent MapReduce job with new workers. Each node's links travel through the job with it, so one job's output is the next job's input (following Lin and Dyer, Section 5.3). Between jobs, the master applies the damping factor and shares out the rank held by nodes without outgoing links.
- **Iterative:** the same job every iteration, run by one set of workers under the Iterative MapReduce controller.
- **Cached Iterative:** each worker keeps its part of the graph, so each iteration sends only the ranks, and the job carries no links.

### k-means

Three versions with the same structure as PageRank, in `algorithms/kmeans.py`. The mapper assigns each point to its nearest center and emits the point with a count of one; the reducer adds up the points and counts for each center; the master divides to get the new centers. Cached Iterative keeps the points on the workers, so each iteration sends only the current centers.

## Project Structure

```text
extended-mapreduce-framework/
├── framework/
│   ├── __init__.py
│   ├── communication.py
│   ├── graph_cache.py
│   ├── master.py
│   └── worker.py
│
├── operations/
│   ├── __init__.py
│   ├── mapper.py
│   └── reducer.py
│
├── extensions/
│   ├── __init__.py
│   └── iterative_mapreduce.py
│
├── algorithms/
│   ├── __init__.py
│   ├── graph_generator.py
│   ├── kmeans.py
│   ├── pagerank.py
│   └── word_count.py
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
└── README.md
```

## Performance Experiments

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
| Timed runs            | 315                                         | 90                                            |

### Performance Metrics

The framework records:

- End-to-end execution time
- Median, minimum and maximum execution time
- Iteration counts
- Convergence status
- Messages and bytes through the master per iteration
- Messages and bytes for the one-time cache setup (Cached Iterative only)

Message sizes come from one extra, untimed run per configuration, because measuring them slows a run down. Per-iteration numbers count each iteration's MapReduce tasks, not worker startup or shutdown.

## Experimental Results

All 405 timed runs (315 PageRank, 90 k-means) completed and converged. In every run, the three implementations of each workload took the same number of iterations.

Execution times are median end-to-end times over 3 repetitions, including worker startup, with the fastest and slowest repetition in parentheses. Bytes are the total size of all messages through the master in one iteration, in both directions. Every iteration sends 4 messages per worker through the master, a MAP and a REDUCE task and their two results, and the Cached Iterative setup sends 2 per worker. Baseline and Iterative send the same data, so they share a column, which shows Baseline's bytes. In some runs with 4-16 workers, Iterative sends slightly more: up to 32 bytes per iteration for PageRank and 56 for k-means, under 0.4%. It keeps one master for the whole run, and once its task IDs pass 255 each one takes an extra byte.

### PageRank: Median Runtime for Small Graphs (milliseconds)

The runs took 14, 16, 12 and 7 iterations at 10, 50, 100 and 500 nodes.

| Nodes | Edges  | Workers | Baseline               | Iterative           | Cached              |
| ----- | ------ | ------- | ---------------------- | ------------------- | ------------------- |
| 10    | 10     | 1       | 648.8 (644.9-715.7)    | 49.4 (48.2-53.1)    | 65.3 (55.0-82.7)    |
| 10    | 10     | 2       | 600.4 (542.5-774.7)    | 58.8 (42.4-89.4)    | 64.0 (40.8-67.5)    |
| 10    | 10     | 4       | 623.9 (614.6-643.5)    | 50.0 (49.7-54.9)    | 52.9 (51.7-54.3)    |
| 10    | 10     | 8       | 764.9 (721.9-771.8)    | 73.0 (70.8-79.2)    | 75.2 (73.6-79.5)    |
| 10    | 10     | 16      | 1169.9 (1156.0-1183.0) | 108.7 (105.9-119.8) | 115.8 (115.1-117.0) |
| 50    | 197    | 1       | 824.4 (823.4-993.1)    | 49.9 (49.0-50.1)    | 56.6 (44.7-71.2)    |
| 50    | 197    | 2       | 835.2 (735.8-839.8)    | 50.7 (45.6-104.0)   | 51.3 (43.8-82.0)    |
| 50    | 197    | 4       | 696.8 (651.6-734.2)    | 55.0 (49.7-68.6)    | 52.5 (51.3-66.2)    |
| 50    | 197    | 8       | 890.8 (882.3-921.5)    | 79.8 (74.3-80.8)    | 83.8 (78.8-84.3)    |
| 50    | 197    | 16      | 1311.8 (1303.2-1328.2) | 120.2 (112.5-134.6) | 130.7 (123.3-133.7) |
| 100   | 786    | 1       | 629.9 (519.1-654.4)    | 49.0 (44.3-54.7)    | 54.3 (44.1-78.6)    |
| 100   | 786    | 2       | 576.7 (525.6-632.2)    | 55.1 (44.3-69.1)    | 52.0 (48.9-77.0)    |
| 100   | 786    | 4       | 585.0 (551.4-599.1)    | 74.4 (59.6-75.3)    | 61.7 (57.1-67.3)    |
| 100   | 786    | 8       | 679.2 (670.0-684.5)    | 71.0 (70.7-72.2)    | 76.9 (70.5-77.1)    |
| 100   | 786    | 16      | 988.0 (968.5-1022.7)   | 114.6 (112.5-124.6) | 117.2 (115.1-129.1) |
| 500   | 19,953 | 1       | 451.4 (352.5-486.8)    | 138.0 (137.4-203.3) | 85.1 (69.0-102.7)   |
| 500   | 19,953 | 2       | 399.4 (339.8-427.3)    | 76.5 (76.4-87.8)    | 57.4 (56.8-61.8)    |
| 500   | 19,953 | 4       | 376.5 (366.1-404.7)    | 80.6 (75.7-109.4)   | 69.5 (67.3-72.9)    |
| 500   | 19,953 | 8       | 411.1 (410.7-417.7)    | 107.4 (88.8-109.5)  | 75.7 (72.5-94.8)    |
| 500   | 19,953 | 16      | 636.3 (615.1-644.4)    | 142.0 (138.1-155.6) | 113.2 (111.7-134.7) |

### PageRank: Median Runtime by Graph Size and Worker Count (milliseconds)

The runs took 6, 5 and 5 iterations at 1,000, 2,000 and 4,000 nodes.

| Nodes | Edges     | Workers | Baseline               | Iterative              | Cached                 |
| ----- | --------- | ------- | ---------------------- | ---------------------- | ---------------------- |
| 1000  | 80,285    | 1       | 590.2 (572.2-726.2)    | 395.0 (389.9-438.7)    | 126.1 (116.8-174.0)    |
| 1000  | 80,285    | 2       | 511.6 (478.3-544.7)    | 302.9 (225.8-339.5)    | 111.3 (101.9-118.5)    |
| 1000  | 80,285    | 4       | 412.8 (411.4-429.2)    | 204.3 (180.2-226.5)    | 112.8 (102.8-118.5)    |
| 1000  | 80,285    | 8       | 424.0 (388.4-433.0)    | 166.1 (153.6-207.7)    | 95.5 (92.7-97.0)       |
| 1000  | 80,285    | 16      | 601.4 (598.1-606.0)    | 232.0 (228.8-257.7)    | 139.4 (134.2-148.2)    |
| 2000  | 320,140   | 1       | 1709.0 (1597.9-1730.2) | 1564.7 (1562.4-1574.0) | 347.3 (329.8-402.8)    |
| 2000  | 320,140   | 2       | 885.2 (872.7-995.0)    | 733.6 (720.9-740.6)    | 203.5 (175.3-209.3)    |
| 2000  | 320,140   | 4       | 709.0 (681.7-727.6)    | 567.0 (536.1-578.3)    | 157.9 (146.1-199.1)    |
| 2000  | 320,140   | 8       | 696.2 (674.3-706.7)    | 469.0 (466.4-476.5)    | 154.0 (132.3-155.8)    |
| 2000  | 320,140   | 16      | 767.6 (757.2-772.7)    | 541.6 (514.5-555.0)    | 186.0 (185.0-196.2)    |
| 4000  | 1,278,751 | 1       | 7688.9 (7167.3-7952.9) | 7240.0 (7215.3-7302.4) | 1304.2 (1278.2-1318.9) |
| 4000  | 1,278,751 | 2       | 3453.0 (3432.0-3502.5) | 3353.5 (3311.8-3378.1) | 700.2 (692.4-711.5)    |
| 4000  | 1,278,751 | 4       | 2042.3 (1982.6-2079.2) | 1937.7 (1891.5-1938.4) | 366.7 (364.3-369.8)    |
| 4000  | 1,278,751 | 8       | 1797.1 (1735.5-2118.4) | 1539.3 (1531.2-1578.2) | 303.7 (297.3-321.8)    |
| 4000  | 1,278,751 | 16      | 2191.1 (2153.0-2218.8) | 1740.4 (1668.6-1963.7) | 361.8 (358.5-364.9)    |

### PageRank: Data Through the Master per Iteration (KB)

| Nodes | Workers | Baseline and Iterative | Cached  | Saved | Cached setup (once) |
| ----- | ------- | ---------------------- | ------- | ----- | ------------------- |
| 10    | 1       | 1.2                    | 0.8     | 37%   | 0.3                 |
| 10    | 2       | 1.7                    | 1.2     | 31%   | 0.5                 |
| 10    | 4       | 2.6                    | 2.0     | 22%   | 0.8                 |
| 10    | 8       | 4.2                    | 3.6     | 13%   | 1.6                 |
| 10    | 16      | 7.2                    | 6.8     | 5%    | 3.1                 |
| 50    | 1       | 5.8                    | 2.9     | 50%   | 0.9                 |
| 50    | 2       | 7.5                    | 4.2     | 44%   | 1.1                 |
| 50    | 4       | 9.8                    | 5.9     | 40%   | 1.5                 |
| 50    | 8       | 12.6                   | 8.3     | 34%   | 2.2                 |
| 50    | 16      | 16.5                   | 12.0    | 27%   | 3.8                 |
| 100   | 1       | 14.4                   | 5.5     | 62%   | 2.4                 |
| 100   | 2       | 17.6                   | 8.1     | 54%   | 2.6                 |
| 100   | 4       | 23.0                   | 12.2    | 47%   | 2.9                 |
| 100   | 8       | 29.9                   | 17.6    | 41%   | 3.7                 |
| 100   | 16      | 37.5                   | 23.7    | 37%   | 5.3                 |
| 500   | 1       | 238.5                  | 26.9    | 89%   | 53.1                |
| 500   | 2       | 253.7                  | 39.0    | 85%   | 53.3                |
| 500   | 4       | 282.9                  | 62.3    | 78%   | 53.7                |
| 500   | 8       | 340.8                  | 108.4   | 68%   | 54.5                |
| 500   | 16      | 443.1                  | 189.2   | 57%   | 56.0                |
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

| Points  | Workers | Baseline            | Iterative           | Cached              |
| ------- | ------- | ------------------- | ------------------- | ------------------- |
| 10,000  | 1       | 1.42 (1.42-1.51)    | 0.63 (0.63-0.70)    | 0.46 (0.45-0.49)    |
| 10,000  | 2       | 1.27 (1.17-1.31)    | 0.39 (0.38-0.43)    | 0.29 (0.27-0.30)    |
| 10,000  | 4       | 1.10 (1.07-1.14)    | 0.32 (0.28-0.34)    | 0.17 (0.16-0.18)    |
| 10,000  | 8       | 1.29 (1.22-1.32)    | 0.24 (0.24-0.24)    | 0.14 (0.13-0.15)    |
| 10,000  | 16      | 1.88 (1.85-1.91)    | 0.31 (0.25-0.32)    | 0.18 (0.17-0.19)    |
| 100,000 | 1       | 27.15 (26.16-27.56) | 25.50 (24.99-26.08) | 13.80 (13.30-14.96) |
| 100,000 | 2       | 14.47 (14.40-14.52) | 13.49 (13.47-13.52) | 6.59 (6.37-6.64)    |
| 100,000 | 4       | 8.34 (8.29-8.54)    | 8.06 (8.03-8.07)    | 3.04 (3.04-3.14)    |
| 100,000 | 8       | 8.09 (7.62-8.39)    | 6.47 (6.41-6.54)    | 1.92 (1.90-1.95)    |
| 100,000 | 16      | 9.18 (9.11-9.22)    | 5.72 (5.47-5.74)    | 1.50 (1.46-1.51)    |

### k-means: Data Through the Master per Iteration (KB)

| Points  | Workers | Baseline and Iterative | Cached | Saved | Cached setup (once) |
| ------- | ------- | ---------------------- | ------ | ----- | ------------------- |
| 10,000  | 1       | 291.9                  | 2.13   | 99.3% | 250                 |
| 10,000  | 2       | 293.5                  | 3.72   | 98.7% | 250                 |
| 10,000  | 4       | 296.5                  | 6.76   | 97.7% | 251                 |
| 10,000  | 8       | 302.6                  | 12.97  | 95.7% | 251                 |
| 10,000  | 16      | 314.8                  | 25.37  | 91.9% | 253                 |
| 100,000 | 1       | 2,971.4                | 2.13   | 99.9% | 2,569               |
| 100,000 | 2       | 2,973.0                | 3.72   | 99.9% | 2,570               |
| 100,000 | 4       | 2,976.1                | 6.90   | 99.8% | 2,570               |
| 100,000 | 8       | 2,982.3                | 13.24  | 99.6% | 2,571               |
| 100,000 | 16      | 2,994.7                | 25.89  | 99.1% | 2,572               |

### Observations

- Baseline was the slowest in every configuration of both workloads. Starting new worker processes for every iteration costs 0.6-1.3 seconds per run on the small PageRank graphs (10-100 nodes), where Iterative and Cached Iterative finish in 49-131 ms.
- Caching the graph removed 5-99% of PageRank's per-iteration traffic, more on larger graphs. The one-time setup costs about a quarter of one uncached iteration (3.8 MB against 15.3 MB at 4,000 nodes).
- Cached Iterative PageRank was 1.2-3.1 times faster than Iterative at 500-1,000 nodes, 2.9-4.5 times at 2,000 nodes and 4.8-5.6 times at 4,000 nodes.
- On the largest graphs, PageRank's Baseline and Iterative came close (7.7 and 7.2 seconds at 4,000 nodes on one worker), because resending the graph every iteration outweighs worker startup.
- On the smallest graphs (10-100 nodes), more workers didn't help PageRank: the best worker count was only 1.0-1.2 times faster than 1 worker, and 16 workers were 1.6-2.4 times slower than 1. At 500 nodes, 2-4 workers were 1.2-1.8 times faster than 1, but 16 workers were slower than 1 again.
- From 1,000 nodes up, more workers helped PageRank up to 8 workers, except Baseline at 1,000 nodes, which was fastest at 4: at 4,000 nodes, 8 workers were 4.3-4.7 times faster than 1, and at 1,000 nodes 1.3-2.4 times. 16 workers were slower than 8 for every PageRank size and implementation.
- As workers were added, Cached Iterative's PageRank traffic grew (from 219 KB to 1.6 MB per iteration at 4,000 nodes). Each worker's combiner can only merge its own map output, so more workers send more partial sums through the master.
- Caching the points removed 92-99.9% of k-means' per-iteration traffic. Only the 16 centers go out, and one partial sum per cluster comes back from each worker: 2-26 KB per iteration instead of 0.3-3.0 MB. The setup costs a little less than one uncached iteration.
- In the Cached Iterative version, k-means gained much more from additional workers than PageRank, because each point needs real computation (its distance to all 16 centers) for little data. At 100,000 points, Cached Iterative was 9.2 times faster on 16 workers than on 1, and Iterative 4.5 times.
- Cached Iterative's advantage over Iterative in k-means grew with the number of workers, from 1.8 times on 1 worker to 3.8 times on 16 at 100,000 points: as the computation is spread out, resending the points becomes the largest remaining cost.
- Baseline k-means was fastest at 8 workers for 100,000 points and at 4 for 10,000; with more workers, starting them for every iteration (62 or 22 times) outweighed the gain.
- The two k-means sizes converged in different numbers of iterations (22 and 62) because each starts from its own first 16 points, so compare implementations within a size rather than run times across sizes.

Overall, keeping static data on the workers gave the largest and most consistent improvement in both workloads, cutting the data through the master by 5-99.9% per iteration. How much additional workers helped depended on how much computation each byte carries: k-means kept speeding up through 16 workers at 100,000 points, while PageRank stopped improving at about 8 on graphs of 1,000 nodes or more, and earlier on smaller ones. Because k-means still improved at 16 workers, the machine's 16 CPUs are unlikely to be PageRank's limit; the master, which handles all intermediate data, is the more likely bottleneck.

## Limitations

- The framework runs on one machine with 16 logical CPUs, not a cluster: the workers are processes, not separate computers.
- All intermediate data passes through the master. Map output goes back to the master, which groups it and sends it on to the reducers. In the original MapReduce, the master holds only task state and the locations of intermediate files (Dean and Ghemawat, Section 3.2).
- Data stays in memory. Nothing is written to disk or a distributed file system between jobs, so the Baseline versions don't pay the disk costs a real chain of MapReduce jobs would.
- Failed tasks are reported as errors, not re-run on another worker.
- Every reducer is also used as a combiner, so reducers must give the same result on partial groups of values.
- The inputs are synthetic: random graphs, and points scattered around random centers.
- Timings vary between runs and between days, by about 20% on this machine.
- The implementation is intended for academic evaluation rather than production-scale distributed computing.

## References

Dean, J., and Ghemawat, S. (2004). _MapReduce: Simplified Data Processing on Large Clusters._ Proceedings of OSDI.

Lin, J., and Dyer, C. (2010). _Data-Intensive Text Processing with MapReduce._ Morgan & Claypool.

Additional research references are included in the accompanying term paper.
