### 1. What is Spark ?
* Spark is a general purpose in-memory compute engine.
* Apache Spark™ is a multi-language engine for executing data engineering, data science, and machine learning on single-node machines or clusters.
* A plug and play compute engine. Plug it with any storage system(Local storage, HDFS, Amazon S3) and plug it with any resource manager(YARN, MESOS, KUBERNATES).
* SPARK provides low latency performance because it involves less disk read and write operations hence faster.

***

### 2. Difference b/w Spark & MR ?	             
![Diff_bw_Spark_MR](https://github.com/user-attachments/assets/084dce69-e6c8-4a7d-ab69-6ef527e25e73)              
Future Reference: https://www.geeksforgeeks.org/difference-between-mapreduce-and-apache-spark/

***

### 3. Explain Architecture of Spark ?
**Spark Architecture**

The Spark follows the master-slave architecture. Its cluster consists of a single master and multiple slaves.
The Spark architecture depends upon two abstractions:
* Resilient Distributed Dataset (RDD)
* Directed Acyclic Graph (DAG)

**Resilient Distributed Datasets (RDD)**
It is a key tool for data computation. It enables you to recheck data in the event of a failure, and it acts as an interface for immutable data. It helps in recomputing data in case of failures, and it is a data structure. There are two methods for modifying RDDs: **<ins>transformations and actions</ins>.**
The Resilient Distributed Datasets are the group of data items that can be stored in-memory on worker nodes. Here,
* Resilient: Restore the data on failure.
* Distributed: Data is distributed among different nodes.
* Dataset: Group of data.

**Directed Acyclic Graph (DAG)**
The driver converts the program into a DAG for each job. Since transformations are Lazy, no actual computation has happened but a diagram will be created in the backend. Every time we execute a spark statement an entity to this diagram has been made. This diagram is technically called as DAG. Execution happen when action is encountered before that only entries are made into DAG.
Let's understand the Spark Architecture.
![Spark_Architecture](https://github.com/user-attachments/assets/0cfdfd86-67ea-4ea4-82ae-85423535a71e)

### Driver Program
The Driver Program is a process that runs the main() function of the application and creates the SparkContext object. The purpose of SparkContext is to coordinate the spark applications, running as independent sets of processes on a cluster.
To run on a cluster, the SparkContext connects to a different type of cluster managers and then perform the following tasks: -
* It acquires executors on nodes in the cluster.
* Then, it sends your application code to the executors. Here, the application code can be defined by JAR or Python files passed to the SparkContext.
* At last, the SparkContext sends tasks to the executors to run.

### Cluster Manager
* The role of the cluster manager is to allocate resources across applications. The Spark is capable enough of running on a large number of clusters.
* It consists of various types of cluster managers such as Hadoop YARN, Apache Mesos and Standalone Scheduler.
* Here, the Standalone Scheduler is a standalone spark cluster manager that facilitates to install Spark on an empty set of machines.

### Worker Node
* The worker node is a slave node
* Its role is to run the application code in the cluster.

### Executor
* An executor is a process launched for an application on a worker node.
* It runs tasks and keeps data in memory or disk storage across them.
* It read and write data to the external sources.
* Every application contains its executor.

### Task
* A unit of work that will be sent to one executor. 

**Future Reference:** 
1. https://www.javatpoint.com/apache-spark-architecture
1. https://www.interviewbit.com/blog/apache-spark-architecture/

***

### 4. What is RDD ?
**Resilient Distributed Datasets**
Resilient Distributed Datasets (RDD) is a fundamental data structure of Spark. It is an immutable distributed collection of objects. Each dataset in RDD is divided into logical partitions, which may be computed on different nodes of the cluster. RDDs can contain any type of Python, Java, or Scala objects, including user-defined classes.

Formally, an RDD is a read-only, partitioned collection of records. RDDs can be created through deterministic operations on either data on stable storage or other RDDs. RDD is a fault-tolerant collection of elements that can be operated on in parallel.

There are two ways to create RDDs − parallelizing an existing collection in your driver program, or referencing a dataset in an external storage system, such as a shared file system, HDFS, HBase, or any data source offering a Hadoop Input Format.

***

### 5. How Spark achieves Fault tolerance ?
Apache Spark has several ways to handle fault tolerance, including:

**Driver program**
When a node fails, the driver program detects the failure and reschedules the failed tasks to other resources. This helps to use resources efficiently and maintain the application's fault tolerance.

**Resilient distributed datasets (RDDs)**
Spark uses RDDs to recover lost data and recompute missing partitions. RDDs achieve fault tolerance through a combination of immutability, lineage information, data replication, checkpointing, task recovery, speculative execution, and data locality awareness.

**Lineage**
Spark maintains a directed acyclic graph (DAG) of transformations applied to RDDs. It can rebuild lost data by rerunning operations on the fly.

**Checkpointing**
Checkpointing allows you to save the state of an RDD to a reliable distributed file system like HDFS. In structured streaming, the engine uses checkpointing and write ahead logs to record the offset range of the data being processed in each trigger. 

Future Reference: 
[Spark Fault Tolerance](https://medium.com/@omarlaraqui/how-apache-spark-is-fault-tolerant-89edfb27145b)

***

### 6. What is Transformation & Action in Spark ?

In Apache Spark, transformations and actions are operations that work with RDDs (resilient distributed datasets):

**Transformations**
Define the logical execution plan for data flow and create new datasets from existing ones. Transformations are lazy, meaning they don't execute until an action is called on the RDD. Examples of transformations include filter, groupBy, and map.

**Actions**
Trigger the execution of the logical plan and return a value to the driver program. Actions perform computations on the dataset and can either write data to external storage or return results to the driver application. Examples of actions include take, collect, and reduce.

***

### 7. Diff b/w Narrow & Wide Transformation ?

In Apache Spark, transformations are operations that create a new RDD (Resilient Distributed Dataset) from an existing one. There are two types of transformations in Spark: Narrow and Wide.

**Narrow Transformations** are operations where each input partition of an RDD is used to compute only one output partition of the resulting RDD. Narrow transformations are preferred because they allow for more efficient processing, as they can be executed in parallel on individual partitions without the need for shuffling or data movement across the cluster.

Examples of narrow transformations include:
* map()
* filter()
* union()
* coalesce()
* repartition()

**Wide Transformations,** on the other hand, are operations where each input partition of an RDD is used to compute multiple output partitions of the resulting RDD. Wide transformations require shuffling or data movement across the cluster to redistribute the data, which can be expensive in terms of performance and network overhead.

Examples of wide transformations include:
* groupByKey()
* reduceByKey()
* join()
* cogroup()
* distinct()

In wide transformation (shuffling ) is involved and so the data is written to disk thereby making it a costly and slow transformation .

In a DAG a new stage is created for every wide transformation.

For *optimization* one must reduce usage of wide transformation if possible or at least apply as many narrow transformations before proceeding to wide transformation.

In general, it is recommended to use narrow transformations whenever possible to optimize performance and minimize data movement across the cluster. However, there are cases where wide transformations are necessary to achieve the desired computation, such as aggregations or joins that require combining data across multiple partitions.

In summary, narrow transformations are operations where each input partition is used to compute one output partition, while wide transformations are operations where each input partition is used to compute multiple output partitions. Narrow transformations are preferred because they are more efficient and require less data movement across the cluster, but there are cases where wide transformations are necessary for certain types of computations.

***

### 8. What is difference between DAG & LINEAGE ?

**RDD Lineage**

— RDD lineage refers to the logical sequence of transformations that were applied to create an RDD from its source data or other RDDs.

— It represents the history of how data is derived and transformed, step by step, from its original form to the current RDD.

— RDD lineage is used for fault tolerance. When a node fails, Spark can reconstruct lost partitions by reapplying the transformations specified in the lineage.

— Lineage information is recorded for each RDD, which enables Spark to recompute lost data efficiently without needing to store the entire dataset.

— RDD lineage ensures that lost data can be recovered by re-executing only the necessary transformations.

**Spark DAG (Directed Acyclic Graph)**

— A Spark DAG is a directed acyclic graph that represents the logical execution plan of a Spark application.

— It is a higher-level abstraction that encompasses the entire sequence of transformations and actions applied to RDDs.

— The DAG includes stages, which group together transformations that can be executed together in a single pass (e.g., map and filter in the same stage).

— Stages are further divided into tasks, which are individual units of work that can be executed in parallel by Spark’s executors.

— Spark DAG optimization involves analyzing the dependencies between transformations and optimizing the execution plan to minimize data shuffling and improve performance.

— When multiple transformations are applied to an RDD the resulting logical plan is formed. This lineage captures the sequence of transformations applied to the original data. When an Action operation is encountered the logical plan is submitted to the Catalyst Optimizer for further optimization and execution planning.
 
 Logical Plan --> Catalyst Optimizer --> DAG Schedular --> Physical Plan(DAG)
 
— The Catalyst Optimizer in Spark applies its inherent algorithms to produce the finalized plan, which is then handed over to the DAG Scheduler. The role of the DAG Scheduler is to generate the Physical Plan in the form of a Directed Acyclic Graph (DAG) splitting the execution process into stages.

— DAG is very helpful in execution point of view and also tells us stage dependencies over each other.

***

9. What is Partition and how Spark partitions the Data ?
10. What is Spark Core ?
11. What is Spark Driver or Driver Program ?
12. What is Spark Executors ?
13. What is worker node ?
14. What is Lazy evaluation in Spark ?
15. What is Pair RDD in spark ?
16. Diff b/w Persist() and Cache() in Spark ?
17. What is serialization and deserialization ?
18. Kryo based serialization vs java based serialization ?
19. Diff b/w map() and flatmap() ?
20. What are various level of Persistence in Spark ?
21. What is Accumulator in Spark ?
22. What is Broadcast variable in Spark ?
23. What is checkpointing in Spark ?
24. What is Spark Context ?
25. What is Executor memory in Spark ?
26. Static resource allocation
    Dynamic resource allocation
		--executor-memory
		--executor-cores
		--num-executors
27. Explain Spark Stages ?
28. Diff b/w coalesce() & repartition() in Spark ?
29. What is Spark SQL ?
30. Diff b/w RDD vs Dataframe & Dataset in Spark ?
31. How Spark SQL is Different from HQL & SQL ?
32. What is Catalyst Optimizer ?
33. What is Spark streaming ?
34. What is DStream ?
35. What is checkpointing in Spark streaming ?
36. How to create Micro batch and its benefit ?
37. What is windowing in Spark streaming ?
38. Will you able to do Datasets in Python ?
39. How to join two tables by using dataframes ?
40. How to remove duplicate records in dataframe ?
41. Difference between repartition and Coalesce ?42. How to add columns in Dataframe ?
43. Difference between list and Tuple ?
44. Difference between def and lambda ?
45. How works Lazy Evolution in spark?
46. How to Join two larger table in Spark?
47. How to read the parquet file format in spark ?
48. How to tune spark executor, cores and executor memory ?
49. What is Narrow and wide transformation in spark ?
50. Default partition size in spark ?
51. ls there any use of running spark program on a single machine ?
52. How will you find how many resources are available in YARN ?
53. Difference between Cluster and Client Mode ?
54. Explain about the Dynamic Allocation in spark ?
55. What is Repartition? Is it possible to reduce the partition?
56. How will you extract only different data’s from two different tables?
57. Who will run the spark job in your team ?
58. Explain about Ingestion process?
59. Explain about Tungsten?
60. How will you join two bigger table in spark?
61. How to validate the data once ingestion is done?
62. Difference between df vs datasets.
63. Find counts based on age group. write code in Pyspark & scala
64. need to find word like “Error” in a log file by using pyspark.
65. Explain about Executor node in spark.
66. Difference between Hadoop & Spark.
67. How to find duplicate value in SQL?
68. Difference between Row Number and Dense Rank Method in SQL.
69. How to find 2nd largest Number in the table?70. Difference between List and Tuple.
71. What is difference between batch and real time Processing?
72. How can Apache Spark be used alongside Hadoop?
73. What's the difference between repartition and coalesce?
74. What's the difference between flatmap and map?
75. What is the difference between reduceByKey and GroupByKey?
76. Why Dataset is preferred compared to Data frame?
77. How to submit the spark Job?
78. What is difference between DAG and lineage graph?
79. What is catalyst optimiser?
80. Difference between data frame and dataset.
81. What is tungsten optimisation?
82. What are the techniques you used to tune ur spark application?
83. Difference between broadcast and accumulators.
84. What is broadcast join?
85. What is difference between spark context and spark session?
86. Types of transformation and difference.
87. What are the operations of data frame?88. Why people are going with spark why not map reduce?
89. What is difference between partitioning and bucketing?
90. How do you handle incremental data?
91. Explain the Yarn architecture.
92. Repartition and Coalese.
93. Spark context and spark session.
94. Role in ur current project.
95. Day to day activity in office.
96. What type of complex queries u have handled in spark sql?
97. How do “reducers” communicate with each other?
98. What is Apache Spark?
99. Define RDD.
100. Explain the key features of Apache Spark.
101. Name the components of Spark Ecosystem.
102. What is rdd lineage?
103. What is dstream?
104. What are the advantages of combiner?
105. Can we always use a combiner?
106. Different schedulers in yarn.
107. SPARK:
	- how is spark better than Hive.
	- processing big tables in spark.
	- UDF in spark.
	- Difference between RDDs, Dataframes and Datasets.
	- Benefits of window function.
	- difference between window functions and group by.
	- how can we add a column to a dataframe.
	- difference between logical and physical plan.
	- benefits of scala over python.
	- how to enforce schema on a data frame.	- benefits of enforcing schema over default schema.
	- Lazy evaluation.
	- how do we submit jar files in spark.
108. What is spark config? Can you configure CPU cores in SparkContext?
109. What is RDD?
110. How does partition happen while creating RDD?
111. Why is Spark fast than traditional hadoop?
112. What is Spark?
113. What is Map and Flat Map operation Spark?
114. What is persistence and Cache in Spark? Tell me the use case to use both?
115. Why is Spark Lazily Evaluated?
116. Lets say you have a csv file of 10 columns,the 10th column is the address column which have a comma separated values. 
     How would you replace the comma separated value with spaces after loading the file into RDD?
117. Suppose we have file that we do not want to be partitioned after loading in Spark?How would you achieve it?
118. load the 1 GB file into memory and then apply the filter operation and then saved the file into HDFS? How many files will be created in hdfs?
119. What is narrow and Wide transformation?
120. I am getting memory out of exception using GroupBy Key and want to resolve it but do not want to apply another transformation. 
     How would you do that?
121. I want to create No sql table on top of data frames how would you do that?
122. What are different modes in Spark?
123. How would you replace null value in DF with 0?
124. I have to rename a column in DF to some other name, How would you do it?
125. Difference between SparkContext and SparkSession.
126. Difference between Spark1.6 and 2.x.
127. How do you create a DataFrame?
128. Tell me the syntax to create a RDD from a file.
129  If you are reading from the CSV or text File will you follow the same approach or different in spark?
130. Let’s say that you are reading from a csv file and creating one DF which has two columns ID and Name, can you select the rows which starts with ‘S’.
131. How do you decide the number of executors? How much memory will you allocate to the driver in this case?
132. Let us say that there is one function where in you pass the date and you have to check the format of date as ‘mm-dd-yyyy’ also if the use pass invalid          date, that has to be detected to?
133. Lets say that you have an array of elements and you need to remove duplicates from it? How will you do it? Also you need to identify duplicates?
134. In what scenario we will use coalesce and repartition?
135. If you have a 10 GB data table and 100 GB data table which table need to be broad casted?
136. What is a diamond problem in spark and how will you resolve it?