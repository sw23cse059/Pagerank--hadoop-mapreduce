# PageRank using Hadoop MapReduce

A Java/Maven example that runs PageRank as a sequence of MapReduce jobs. Each job is one iteration.

## Requirements
- Java 8 or compatible
- Apache Hadoop 3.3.6
- Maven 3.x

## Input format
Each line contains a node, a tab, and its comma-separated outgoing neighbours:
```text
A    B,C
B    C
C    A
D    C
```
Use `-` or an empty neighbour field for a node with no outgoing links. Every node should appear as a source row in the input.

## Build
```bash
mvn clean package
```

## Run (Hadoop)
Upload the graph file to HDFS, then run:
```bash
hdfs dfs -mkdir -p /pagerank/input
hdfs dfs -put input/graph.txt /pagerank/input/
hadoop jar target/pagerank-hadoop-mapreduce-1.0.0.jar /pagerank/input/graph.txt /pagerank/output 5
```

Read the final iteration:
```bash
hdfs dfs -cat /pagerank/output/iteration-5/part-r-00000
```

## How it works
1. Mapper emits the node's adjacency list and distributes its rank equally to outgoing neighbours.
2. Reducer adds incoming rank contributions and applies `PR = 0.15 + 0.85 * incoming`.
3. The driver repeats the job for the requested number of iterations.

## Note
This is a beginner-friendly implementation. It does not redistribute rank from dangling nodes (nodes with no outgoing links), and it assumes the input contains one row for every graph node. For production-grade PageRank, add dangling-mass redistribution and convergence checking.
