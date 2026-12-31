# QueryFlow

This repository contains the research implementation for **Executing Recurring Queries Efficiently Using Stream Processing**.

## Overview

Monitoring dashboards often submit the same aggregation query over successive time windows. Because these windows overlap, evaluating each query independently can aggregate the same events many times.

QueryFlow detects recurring query patterns from observed arrivals and uses them to predict future windows. It computes partial aggregates as events arrive and shares them across queries with the same template, including queries with different window lengths. When a query arrives, QueryFlow aggregates the retained raw events needed at the actual window boundaries and asks PostgreSQL to process any uncovered intervals. The prototype supports `COUNT(*)` and integer `SUM`.

## Repository Structure

| Path | Contents |
| --- | --- |
| [`src/Dehoc/Util/`](src/Dehoc/Util/) | Pattern detection, slice scheduling, and shared query execution. |
| [`src/Dehoc/Generator/`](src/Dehoc/Generator/) | Synthetic event and query generators, dataset loading, and replay. |
| [`src/Database/`](src/Database/) | PostgreSQL storage and the DB-only baseline. |
| [`src/FixedSlicing/`](src/FixedSlicing/), [`src/IndependentPattern/`](src/IndependentPattern/), [`src/UWheel/`](src/UWheel/) | FixedSlice, NoSharing, and the µWheel adapter, respectively. |

## Quick Start

1. Import `pom.xml` as a Maven project in your IDE and select JDK 17.
2. Start PostgreSQL and set `DEHOC_JDBC_URL`, `DEHOC_DB_USER`, and `DEHOC_DB_PASSWORD` in the run configuration.
3. Run the `main` method in [`Dehoc.DehocDemo`](src/Dehoc/DehocDemo.java). The default run generates a small workload and checks the query results against PostgreSQL.

## Dataset

Download `debs2022-gc-trading-day-08-11-21.csv` from the [DEBS 2022 Grand Challenge dataset](https://doi.org/10.5281/zenodo.6382482), provided by Infront Financial Technology GmbH. Save it locally and pass its path to the program. The reader accepts CSV and gzip-compressed CSV. It reads prices from the `Last` column, skips blank prices, and assigns event timestamps in file order according to the replay rate.

To replay the file, run [`Dehoc.Generator.Experiment`](src/Dehoc/Generator/Experiment.java) in your IDE. Its program arguments are the mode (`verify` or `bench`), the dataset path, and a fresh output directory, in that order. To run QueryFlow alone, add `dehoc` as the fourth argument. The query generator creates the recurring window queries used during replay.
