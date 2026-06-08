# Publisher Subscriber Data Generator - Evaluation Report

**1. Evaluation Parameters**

- **Processor Setup**:
  - 12th Gen Intel(R) Core(TM) i5-12450H
  - Base speed: 2.00 GHz
  - Sockets: 1
  - Cores: 8
  - Logical processors: 12
- **Messages Generated**: 100,000 Publications and 100,000 Subscriptions
- **Parallelization Type**: Multi-processing (using Python's `ProcessPoolExecutor`)
- **Parallelism Factors Tested**: 1 (Sequential), 2, and 4 processes

**2. Performance Results**

The table below shows the total execution time (generating both files) for the tested parallelism factors:

| Parallelism Factor (Processes) | Total Execution Time (s) |
| ------------------------------ | ------------------------ |
| 1                              | 0.8998                   |
| 2                              | 0.5754                   |
| 4                              | 0.4623                   |

As seen in the results, increasing the number of processes significantly reduces the total execution time, achieving an almost 2x speedup when moving from 1 to 4 processes.

**3. Implementation Details & Optimizations**

**Multi-Processing Technique:**
We chose multi-processing instead of multi-threading to bypass Python's GIL limitation. This allows our CPU-heavy data generation to run truly in parallel across multiple cores. To avoid write conflicts (race conditions), each process writes its data into a separate temporary file. At the end, the main program simply merges all these files together.

**Exact Distribution Guarantee:**
Following the assignment hint, we avoided using simple random probability checks (like `if random() < 0.9`), as they do not guarantee an exact distribution. Instead, to achieve exactly a 90% frequency for a field, we pre-calculated a list containing exactly 90,000 `True` values and 10,000 `False` values. We then shuffled this list and popped elements from it for each subscription. This method guarantees 100% mathematical precision for all configured field and operator frequencies.

**4. Data Validation & Statistics**

To verify the correctness of our generation algorithm, we analyzed the generated files. The plots below demonstrate that the actual generated field presence and operator frequencies match our expected mathematical configurations.

![Validation Statistics](results.png)
