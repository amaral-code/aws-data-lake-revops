# Data lake with S3, Glue and Athena · NovaTech

[![CI](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml)

[Português](README.md)

A bronze/silver/gold data lake for NovaTech, a fictional B2B SaaS: two PySpark Glue jobs and Athena queries over the Salesforce copies from project 05. Project 06 of a series. **Half of it is live on AWS since 2026-12-03** (free plan, expected to last until June 2027): the catalog and Athena; AWS refused to create Glue jobs and the crawler in this new account, so the layers were produced by the same PySpark jobs outside AWS.

## Explain it in 1 minute

1. **Problem:** bronze keeps every version of every record, duplicates on purpose. Summing it directly gives 334 open-deal rows and R$ 8.67M; the truth is 94 deals and R$ 2.29M.
2. **Decision:**
   - three S3 layers, PySpark on Glue 5, and Athena;
   - silver keeps history (`valid_from`, `valid_to`), not only the current row;
   - Spark is overkill for 2 MB, and the docs say so. It stayed because the same code runs locally, in CI and on AWS.
3. **Engineering:**
   - the catalog is generated from the same contract the jobs use;
   - quarantine has a 1% ceiling and stops **before** writing;
   - Athena workgroup capped at 100 MB per query;
   - CloudFormation, 36 tests, and the jobs run in the official Glue image in CI.
4. **Proof:**
   - the 31-day funnel matches the generator;
   - the 4 queries on real Athena match DuckDB;
   - on the org's real bronze, 7 of 7 conversion channels match the generator.
5. **What went wrong:** on the real bronze, the job succeeded and published **0% conversion on every channel**. The migration (03) loads converted leads as opportunities, and only the opportunity keeps the channel. Gold now counts by opportunity and refuses to publish if every channel is 0%.

## Details

Bronze keeps every version, so summing it overcounts almost fourfold. Three S3 layers, PySpark on Glue 5, Athena; silver keeps history (`valid_from`/`valid_to`). Catalog generated from the same contract as the jobs, a 1% quarantine ceiling that stops before writing, a 100 MB per-query cap, 36 tests and the jobs run in the official Glue image in CI. Decisions with alternatives in `docs/decisoes.md`, incident steps in `docs/runbook.md`.

## Problem

Bronze keeps every version with intended duplicates. Summing it directly shows 334 open-deal rows worth R$ 8.67M; the truth is 94 deals and R$ 2.29M.

## Result

The daily pipeline matches the source generator on all 31 days, including test deals that existed and were later deleted. Re-running changes nothing. At today's size partitioning saves nothing, because Athena bills at least 10 MB per query; with 1,000x more (fabricated) rows, Parquet cuts CSV's cost from US$ 1.354 to about 0.05 per thousand queries. At list price Glue dominates: two one-minute daily jobs cost about US$ 0.88 a month. Seven deliberate code mutations were all caught. **Run on the real bronze from the org (2026-12-10), the job succeeded while publishing 0% conversion on all 7 channels:** the migration (project 03) loads converted leads as opportunities, and only the opportunity keeps the channel. Gold now counts new-business opportunities no lead points to, and refuses to publish if every channel is 0%; all 7 channels now match the generator (16.4% to 32.9%). The same run showed deleted test deals with no amount stuck in quarantine; they now pass. On real Athena the four queries returned the same values as DuckDB, reading 219 to 39,805 bytes. Format comparison bytes are computed from Parquet footers; overwrites are not atomic; history before the first load does not exist.

## License

MIT
