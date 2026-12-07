# Data-Intensive Computing: Hadoop, Spark, Kafka and GraphX Labs with a Twitter Sentiment Capstone

[![CI](https://github.com/DmitrySiniukov/data_intensive_computing/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/DmitrySiniukov/data_intensive_computing/actions/workflows/ci.yml?query=branch%3Amaster)
[![License: Apache-2.0 (scoped)](https://img.shields.io/badge/license-Apache--2.0%20(scoped)-blue)](#license)
![Scala 2.11.8](https://img.shields.io/badge/Scala-2.11.8-DC322F)
![Apache Spark 2.2.1](https://img.shields.io/badge/Apache%20Spark-2.2.1-E25A1C)
![Java 8](https://img.shields.io/badge/Java-8-007396)

Coursework from KTH's ID2221 Data-Intensive Computing course (autumn 2018), completed by
Miquel Larsson and Dmytro Siniukov (group *LarssonSiniukov*). Four labs cover Hadoop
MapReduce with HBase, Spark and Spark SQL, Spark Streaming with Kafka and Cassandra, and
GraphX. The capstone, **CryptoSentiment**, streams Bitcoin-related tweets through Spark
Streaming, scores them with Stanford CoreNLP, stores them in Elasticsearch and charts them
in Kibana.

This is an archive of 2018-era code. The pinned toolchain (Java 8, Scala 2.11.8,
Spark 2.2.1) is intentionally left as submitted.

## Repository guide

| Path | Contents |
| --- | --- |
| [`lab1/`](lab1/) | Java Hadoop MapReduce: [WordCount](lab1/src/wordcount/WordCount.java), an HBase table-to-table [example](lab1/src/hbase/HBaseMapReduce.java), and [TopTen](lab1/src/topten/TopTen.java), which ranks Stack Exchange users by reputation and writes the top ten into an HBase table. [Handout](lab1/lab1.pdf) |
| [`lab2/`](lab2/) | Spark RDD and Spark SQL notebooks: [warm-up](lab2/src/notebooks/warmup.ipynb), [web server log analysis](lab2/src/notebooks/spark.ipynb), [election results with Spark SQL](lab2/src/notebooks/sparksql.ipynb). The input data was removed because it was too large (see [this note](lab2/src/notebooks/DATA_IS_REMOVED_BECAUSE_ITS_TOO_HEAVY.txt)). [Handout](lab2/lab2.pdf) |
| [`lab3/`](lab3/) | Two separate sbt builds: a Kafka [producer](lab3/src/generator/Producer.scala) that emits random `key,value` pairs, and a Spark Streaming [consumer](lab3/src/sparkstreaming/KafkaSpark.scala) that keeps a running per-key average and writes it to Cassandra. [Handout](lab3/lab3.pdf) |
| [`lab4/`](lab4/) | GraphX notebooks: a small [social network](lab4/src/notebook/graphx_social_network.ipynb) and [song/tag clustering](lab4/src/notebook/graphx_songs.ipynb) over the bundled [data](lab4/src/notebook/data/). [Handout](lab4/lab4.pdf) |
| [`Project/`](Project/) | CryptoSentiment capstone: [`main.scala`](Project/main.scala), [`SentimentAnalyzer.scala`](Project/SentimentAnalyzer.scala), [Elasticsearch mapping](Project/visualization/elasticsearch.sh), [Kibana export](Project/visualization/kibana_dashboard_and_visualizations.json) and [setup notes](Project/README.md) |
| [`FINAL_SUBMISSIONS/`](FINAL_SUBMISSIONS/) | Historical record: the ZIPs, reports and code as submitted, plus three reading assignments. Kept unchanged; the working sources above are where changes go. |

## Quick start

The fastest check needs only **JDK 8** (for example Eclipse Temurin 8) and an
[sbt](https://www.scala-sbt.org/download/) launcher. `Project/project/build.properties`
pins sbt 1.2.3, and any recent launcher downloads that version automatically. Newer JDKs
are not supported by Spark 2.2.1 or Scala 2.11.8.

```bash
cd Project && sbt test
```

The first run downloads roughly 500 MB of dependencies, most of it the Stanford CoreNLP
3.5.2 models jar (337 MB). Success looks like this:

```text
[info] SentimentAnalyzerSpec:
[info] - classes 0 and 1 map to NEGATIVE
...
[info] Tests: succeeded 4, failed 0, canceled 0, ignored 0, pending 0
[info] All tests passed.
[success] Total time: ...
```

The test needs no credentials, network services or datasets beyond the Maven downloads.

## Capstone: CryptoSentiment

![Kibana dashboard from a one-hour run: 4,414 tweets in total, stacked bars of NEGATIVE, NEUTRAL and POSITIVE tweets per 30 seconds, a pie chart dominated by negative sentiment, the BTC price between about 6,420 and 6,432 USD, and average sentiment between about 1.1 and 1.7](Project/visualization/kibana.png)

How data flows through [`Project/main.scala`](Project/main.scala):

1. **Input.** At startup the app prompts on standard input for four Twitter API values
   (consumer key, consumer secret, access token, access token secret). It opens a
   Twitter stream through Apache Bahir's `TwitterUtils` (twitter4j 4.0.4), filtered on
   `Bitcoin` and `$BTC`, and keeps tweets with language `en`.
2. **Micro-batches.** Spark Streaming runs locally (`local[*]`) with 30-second batches.
3. **Price.** For each batch the app fetches the current BTC/USD price from the public
   CryptoCompare endpoint `min-api.cryptocompare.com/data/price`.
4. **Sentiment.** [`SentimentAnalyzer`](Project/SentimentAnalyzer.scala) runs Stanford
   CoreNLP 3.5.2 (`tokenize, ssplit, parse, sentiment`). It takes the class (0–4) of the
   longest sentence and maps it to `NEGATIVE` (0–1), `NEUTRAL` (2) or `POSITIVE` (3–4).
5. **Storage.** Each tweet is written to Elasticsearch as `sentiments/tweet`, with
   `created_at`, `text`, `sentiment`, `sentiment_int` and `price`, using
   `elasticsearch-spark-20` 5.0.2 against `localhost:9200`. A second branch prints a
   15-row Spark SQL sample of each batch to the console.
6. **Dashboard.** Kibana reads the `sentiments` index. The saved dashboard and its five
   visualizations are in
   [`kibana_dashboard_and_visualizations.json`](Project/visualization/kibana_dashboard_and_visualizations.json).

Running the full pipeline requires Elasticsearch 5.x and Kibana 5.x. The mapping uses a
mapping type and the `string` field type, both removed in later versions. Step-by-step
setup is in [`Project/README.md`](Project/README.md), and the
[project report](FINAL_SUBMISSIONS/project/Project_LarssonSiniukov/report.pdf) describes
the original results.

> **Live integrations are unverified.** The Twitter stream uses the 2018-era v1.1
> streaming API through twitter4j. That API has since been retired by X, so expect the
> stream to fail or stay empty unless it is ported to a current API. The CryptoCompare
> request was also not exercised during this review. Only the sentiment label mapping is
> tested.

## Lab notes

### Lab 1: MapReduce, HDFS and HBase

The handout targets Java 8, Hadoop 2.9.0 and HBase 1.2.6. It assumes a running HDFS
NameNode and DataNode, a running HBase, and a `HADOOP_CLASSPATH` that includes HBase:

```bash
export HADOOP_CLASSPATH="$($HADOOP_HOME/bin/hadoop classpath):$($HBASE_HOME/bin/hbase classpath)"
```

Upload the input and create the output table (run from `lab1/src`):

```bash
$HADOOP_HOME/bin/hdfs dfs -mkdir -p /topten_input
$HADOOP_HOME/bin/hdfs dfs -put topten/data/users.xml /topten_input
$HBASE_HOME/bin/hbase shell   # then: create 'topten', 'info'
```

Build and run TopTen (from `lab1/src`). The only argument is the HDFS input path, and
the results go to the HBase table `topten`:

```bash
mkdir -p topten_classes
javac -cp $HADOOP_CLASSPATH -d topten_classes topten/TopTen.java
jar -cvf topten.jar -C topten_classes/ .
$HADOOP_HOME/bin/hadoop jar topten.jar topten.TopTen /topten_input
```

To check the result, run `$HBASE_HOME/bin/hbase shell`, then `scan 'topten'`. Expect ten
rows keyed `1`–`10`, with `info:id` and `info:rep` in descending reputation order. The
[lab report](FINAL_SUBMISSIONS/lab1/lab1_LarssonSiniukov/lab1_report.pdf) shows the
original output. CI only compiles these sources; the cluster commands above were not run
during this review.

### Lab 2: Spark and Spark SQL

The notebooks use a Jupyter kernel named *Spark - Scala* (`spark_scala`) that provides
Spark 2.x `sc` and `spark` objects. The input files
are **not in this repository**. The notebooks expect, relative to the notebook folder:
`data/apache/apache.log`, `data/sql/loudoun_d_primary_results_2016.json`,
`data/sql/friendly_orders.json`, `data/pagecounts`, `data/story/hamlet.txt` and
`data/people/*`. The saved outputs show the original results.

### Lab 3: Spark Streaming, Kafka and Cassandra

Each component is its own sbt build, pinned to sbt 1.2.3, Scala 2.11.8 and JDK 8. The
handout used Kafka 2.0.0 (with ZooKeeper on `localhost:2181`), a topic named `avg`, and
Cassandra 3.11.2 on `127.0.0.1`.

```bash
cd lab3/src/generator && sbt run        # infinite producer to localhost:9092, topic "avg"
```

```bash
cd lab3/src/sparkstreaming && sbt run   # creates keyspace avg_space and table avg if missing
```

Check the output in `cqlsh` with `select * from avg_space.avg;`. CI compiles both builds;
the services were not started during this review. The
[lab report](FINAL_SUBMISSIONS/lab3/lab3_LarssonSiniukov/report.pdf) has sample output.

### Lab 4: GraphX

The notebooks use the same *Spark - Scala* kernel as Lab 2. Copy the notebooks, `figs/`
and `data/` from [`lab4/src/notebook/`](lab4/src/notebook/) into your Jupyter working
directory. The song data (`song_hash.txt`, `tags.txt`, `tag_hash.txt`) is bundled. The
songs notebook links to its source, Cornell's
[playlist dataset](http://www.cs.cornell.edu/~shuochen/lme/data_page.html).

## Requirements at a glance

| Example | Runtime | Data | Credentials / external services |
| --- | --- | --- | --- |
| Capstone test (`sbt test`) | JDK 8, sbt | none | none (Maven downloads only) |
| Capstone app (`sbt run`) | JDK 8, sbt | live tweets | Twitter API keys (legacy, see above), CryptoCompare, Elasticsearch 5.x, Kibana 5.x |
| Lab 1 | JDK 8, Hadoop 2.9.0, HBase 1.2.6 | bundled `users.xml`, WordCount samples | HDFS and HBase running locally |
| Lab 2 | Jupyter with a Spark 2.2 Scala kernel | **omitted**; supply it yourself | none |
| Lab 3 | JDK 8, sbt | generated | Kafka with ZooKeeper, Cassandra |
| Lab 4 | Jupyter with a Spark 2.2 Scala kernel | bundled | none |

## Continuous integration

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on pushes and pull requests
with read-only repository access, on JDK 8 (Temurin), from a fresh checkout. Tracked 2018
sbt caches are removed before building.

| Job | Kind | What it does |
| --- | --- | --- |
| Capstone | behavioral | `sbt -batch test` in `Project/`: compiles both top-level sources and runs the ScalaTest suite |
| Lab 3 (×2) | compile | `sbt -batch compile` in `lab3/src/generator` and `lab3/src/sparkstreaming` (neither has tests) |
| Lab 1 | compile | [`compile-lab1.sh`](.github/scripts/compile-lab1.sh): `javac` against Hadoop 2.9.0 and HBase 1.2.6 jars |
| Structure | structural | [`check_structure.py`](.github/scripts/check_structure.py): every notebook and the Kibana export parse as JSON, and relative Markdown links resolve |

CI needs no credentials, live feeds or omitted datasets. Notebooks are not executed.

## Authors and credits

- **Miquel Larsson** and **Dmytro Siniukov**: lab solutions and the CryptoSentiment
  capstone (see the reports in [`FINAL_SUBMISSIONS/`](FINAL_SUBMISSIONS/)).
- **Amir H. Payberah** (KTH): lab handouts and course-provided starter material,
  including the notebook text and scaffolding, the Lab 1 WordCount and HBase examples, the
  `transformXmlToMap` helper, and the Lab 3 generator and `KafkaSpark.scala` skeleton.
- Datasets: Stack Exchange user dump (`lab1/src/topten/data/users.xml`) and the Cornell
  playlist dataset (Lab 4). Both remain under their original terms.

## License

The Apache License 2.0 in [`LICENSE`](LICENSE) currently covers only these files:

- `.github/` (CI workflow and check scripts)
- `Project/src/test/` (regression test)
- `lab3/src/*/project/build.properties`

**Not yet covered, pending agreement of both co-authors:** the jointly written solution
code in `Project/main.scala`, `Project/build.sbt`, `Project/visualization/elasticsearch.sh`,
`Project/visualization/kibana_dashboard_and_visualizations.json`,
`lab1/src/topten/TopTen.java`, `lab3/src/sparkstreaming/KafkaSpark.scala`, and the
student-written cells of the Lab 2 and Lab 4 notebooks. `Project/SentimentAnalyzer.scala`
is also excluded until its provenance is confirmed.

**Not covered:** course handouts (`lab*/lab*.pdf`), course-provided starter code and
notebook text, datasets, images, `lab1/src/topten.jar` and everything in
[`FINAL_SUBMISSIONS/`](FINAL_SUBMISSIONS/). All rights to these remain with their
respective owners.

Third-party dependencies keep their own licenses, and this license does not change them.
In particular, the capstone depends on Stanford CoreNLP 3.5.2 and its models jar, which
are published under the GNU GPL v3. Any bundled (fat-jar) distribution of CryptoSentiment
must comply with the GPL.
