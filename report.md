# Big Data course, Assignment 2

Innopolis University  
Vladislav Merkulov  
v.merkulov@innopolis.university

## Prerequisites
When I started working on the assignment, the Spark job in `prepare_data.py` was too slow. It ran for about one hour, so I stopped it.

![Screenshot of the long-running Spark job](./report-pictures/spark-job-screenshot.png)

After some research, I found that the image was built for x86/AMD systems, but my MacBook uses an ARM processor. Because of that, the image had to run under emulation on my machine, which added significant overhead to the Spark job runtime.

To solve this problem, I recreated the image locally for my architecture, since the image contains resources that can run on any architecture. To do this, I used the following commands:
```bash

git clone https://github.com/firas-jolha/docker-spark-yarn-cluster.git
cd docker-spark-yarn-cluster
docker buildx build --platform linux/arm64 -t firasj/spark-docker-cluster:latest .

```
Then I used my image for the assignment, changing only the platform.

## Methodology

### Preparing data

For data preparation, I did not introduce anything new. I used the provided script, with a small change in `prepare_data.sh`.

I added the following lines:
1. To remove the previous data and ensure that data preparation starts from the beginning:
```bash
rm -rf data && mkdir -p data
```
2. To allocate memory and ensure that Spark runs successfully on my machine:
```bash
spark-submit --driver-memory 3g --executor-memory 3g prepare_data.py
```
I also removed the line that checks a directory which does not exist at this stage of the assignment:
```bash
hdfs dfs -ls /indexer/data
```

### Indexer tasks 

#### Database design

For this task, it was required to use either Cassandra or ScyllaDB. Since these databases are query-driven, I first thought about what my simple search engine would need.

For the BM25 formula, the queries need to return term frequency (tf), document frequency (df), document length, and the number of documents. To make the database satisfy my requirements, I created the following tables:
1. Table documents, that stores document length and title
```sql
CREATE TABLE IF NOT EXISTS documents (
    doc_id text PRIMARY KEY, 
    doc_len int, 
    title text
);
```
2. Table postings, that stores term frequency of the document, the partition will be the term, because all the search will be about term
```sql
CREATE TABLE IF NOT EXISTS postings (
    term text, 
    doc_id text, 
    tf int, 
    PRIMARY KEY ((term), doc_id)
);
```
3. Table terms, that contain document frequency of the word
```sql
CREATE TABLE IF NOT EXISTS terms (
    term text PRIMARY KEY, 
    df int
);
```
4. Table with statistics for the entire document collection, which stores the average document length and the total number of documents. Here, I used a single collection id as the primary key to keep the collection's document statistics in a single partition.
```sql
CREATE TABLE IF NOT EXISTS collection_stats (
    collection_id text PRIMARY KEY, 
    N bigint, 
    avgdl double
);
```
#### Storing the documents

For storing the documents, I used three MapReduce pipelines.

1. The first pipeline produces the document statistics and posting data.
It outputs posting records with term frequencies and document records with document lengths.
The mapper does all the main work here, so the reducer is just an identity reducer that passes the data unchanged through to the next stage.

##### Mapper 1

![Mapper](./report-pictures/mapper1.png)

##### Reducer 1

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    print(line)
```

2. The second pipeline computes the document frequency for each term. In this stage, the mapper outputs each term with the value `1`, because only the number of documents containing the term matters here, not its term frequency. The reducer then sums these values for each term.

##### Mapper 2

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    parts = line.split('\t')
    term = parts[0]
    print(f"{term}\t1")
```

##### Reducer 2

```python
#!/usr/bin/env python3
import sys

current_term = None
current_df = 0

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    term, count = line.split('\t')
    count = int(count)

    if term == current_term:
        current_df += count
    else:
        if current_term is not None:
            print(f"{current_term}\t{current_df}")
        current_term = term
        current_df = count

if current_term is not None:
    print(f"{current_term}\t{current_df}")
```

3. The third pipeline computes the average document length and the total number of documents. In this stage, the mapper outputs the length of each document, and the reducer aggregates these values to compute the corpus-level statistics.

##### Mapper 3

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    # input: doc_id<TAB>doc_len
    parts = line.split('\t')
    doc_len = parts[1]
    print(f"STATS\t{doc_len}")
```

##### Reducer 3

```python
#!/usr/bin/env python3
import sys

total_len = 0
num_docs = 0

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    _, doc_len = line.split('\t')
    total_len += int(doc_len)
    num_docs += 1

avgdl = total_len / num_docs if num_docs > 0 else 0
print(f"N\t{num_docs}")
print(f"avgdl\t{avgdl}")
```

Then the generated index data is stored in Cassandra.

### Bonus task

For the bonus task, I implemented incremental index updates for a newly added document. Instead of rebuilding the whole index from the full `/data` collection, the script `add_to_index.sh` processes only the new file from the `document_to_add` folder.

The workflow is the following:
1. The new document is copied to HDFS.
2. The first MapReduce pipeline computes term frequencies and the document length for this document.
3. The second MapReduce pipeline computes document frequencies for the terms that appear in the new document.
4. The script `add_to_index.py` updates the corresponding Cassandra tables:
   `documents`, `postings`, `terms`, and `collection_stats`.
5. After that, the file is also copied to the main `/data` folder so that it becomes part of the indexed collection.

I did not use 3rd pipeline, because it will scan the whole documents

This approach makes the update much cheaper than rebuilding the whole index, because only the new document is processed.

## Ranker tasks

For the ranker task, I used the BM25 formula provided by the teacher. 

First, the code reads the required data from Cassandra: collection statistics, document frequencies for the query terms, postings, and document lengths. After that, this data is prepared for Spark processing.

To make the computation more efficient, I used Spark broadcast variables for the shared data: `df`, document lengths, `N`, `avgdl`, and the BM25 parameters. I then used `sc.parallelize(postings)` to distribute the postings across the cluster and compute BM25 scores in parallel.

For each `(term, doc_id, tf)` record, the program computes the BM25 for the document score. Then Spark aggregates these partial scores by document, sorts the results by score, and returns the top 10 most relevant documents.

## Demonstration

To run the project just use `docker compose up` which will run app.sh that runs all the commands

Started the docker container

![Picture 1](./report-pictures/picture1.png)

Putting data to hdfs(1000 documents)

![Picture 2](./report-pictures/picture2.png)

Added data to hdfs

![Picture 3](./report-pictures/picture3.png)

Finish map reduce first pipeline
![Picture 4](./report-pictures/picture4.png)

Finish map reduce second pipeline
![Picture 5](./report-pictures/picture5.png)


Third pipeline


![Picture 6](./report-pictures/picture6.png)

Loaded documents

![Picture 7](./report-pictures/picture7.png)

Loaded postings and terms


![Picture 8](./report-pictures/picture8.png)

First query

![Picture 9](./report-pictures/picture9.png)

Second query

![Picture 10](./report-pictures/picture10.png)

Added new document about macbook

![Picture 11](./report-pictures/picture11.png)

Retrieves a query about macbook

![Picture 12](./report-pictures/picture12.png)

## Findings

The all queries are good interpretable. For example about Russia it returns the documents about history, after adding the document about macbook it returns it after query, but output is a little bit corrupted
