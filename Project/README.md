# CryptoSentiment

![Kibana dashboard with tweet totals, sentiment counts per 30 seconds, a sentiment pie chart, the BTC price and average sentiment over time](visualization/kibana.png)

Spark Streaming app that scores Bitcoin tweets with Stanford CoreNLP and stores them in
Elasticsearch for a Kibana dashboard. The root [README](../README.md#capstone-cryptosentiment)
describes the data flow. All commands below run from this `Project/` directory.

## Requirements

- JDK 8 and an sbt launcher. sbt 1.2.3 is pinned in `project/build.properties`.
- Elasticsearch 5.x and Kibana 5.x on `localhost` (ports 9200 and 5601). The index mapping
  uses a mapping type and the `string` field type, so newer major versions will not
  accept it.
- Twitter API credentials (consumer key and secret, access token and secret). The app
  uses the legacy v1.1 streaming API through twitter4j. That API has since been retired
  by X, so live streaming is unverified and likely needs porting.

## Test without services

```bash
sbt test
```

This runs the ScalaTest suite in `src/test/scala`. No credentials or services are
needed.

## Install Elasticsearch and Kibana (legacy 2018 instructions)

These are the original Debian/Ubuntu steps for the 5.x packages. `apt-key` is deprecated
on current releases, so check Elastic's documentation for the 5.x archive before using
them.

```bash
wget -qO - https://packages.elastic.co/GPG-KEY-elasticsearch | sudo apt-key add -
echo "deb https://artifacts.elastic.co/packages/5.x/apt stable main" | sudo tee -a /etc/apt/sources.list.d/elasticsearch-5.x.list
sudo apt-get update && sudo apt-get install elasticsearch kibana
sudo service elasticsearch start
sudo service kibana start
```

## Create the index

Run this once, before the app's first batch is written. Otherwise Elasticsearch infers its
own mapping and `created_at` is not mapped as a date:

```bash
sh visualization/elasticsearch.sh
```

## Run the app

```bash
sbt run
```

The app prompts for the four Twitter values on standard input. They are not stored in
files or environment variables:

```text
Enter consumer API key:
<YOUR_CONSUMER_KEY>
Enter consumer API key secret:
<YOUR_CONSUMER_SECRET>
Enter access token:
<YOUR_ACCESS_TOKEN>
Enter access token secret:
<YOUR_ACCESS_TOKEN_SECRET>
```

Every 30 seconds it prints the BTC price (from CryptoCompare) and a sample of scored
tweets, and writes the batch to `sentiments/tweet`.

## Import the dashboard

In Kibana, create an index pattern for `sentiments` with `created_at` as the time field.
Then import
[`visualization/kibana_dashboard_and_visualizations.json`](visualization/kibana_dashboard_and_visualizations.json)
under *Management → Saved Objects*. The visualizations refer to the original index-pattern
ID, which is not part of the export, so Kibana may ask you to choose the `sentiments`
pattern during import. This import step was not re-verified during the repository
cleanup.

## Clean up

To remove the data this app wrote, delete only its index:

```bash
curl -X DELETE 'http://localhost:9200/sentiments'
```

The original notes deleted every index (`_all`). Don't do that on an Elasticsearch
instance that holds other data.
