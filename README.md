# vocative-generator

Converts Czech names to the vocative case in bulk.

[![ci](https://github.com/koprjaa/vocative-generator/actions/workflows/ci.yml/badge.svg)](https://github.com/koprjaa/vocative-generator/actions/workflows/ci.yml)
![license](https://img.shields.io/badge/license-MIT-A31F34?style=flat-square)

## What it does

Looks up each name in the form at [sklonuj.cz](https://sklonuj.cz/) and writes the vocative next to it. It reads the CSV in chunks, runs batches concurrently and backs off when the site slows down or rate-limits. Progress is saved to a checkpoint, so an interrupted run picks up where it stopped.

Results depend on the site's page layout. If the site reorders its result table, a lookup can return the wrong case.

## Install

Install the stable Rust toolchain, then run:

```sh
cargo install --path .
```

## Use

Create `names.csv` in the current directory:

```csv
Name
Jan Dvořák
Petr Kučera
```

```sh
vocative-generator
```

It writes `names_with_vocative.csv` with these columns:

```csv
ID,Name,Vocative,Vocative First Name,Vocative Last Name,Error
```

An optional `ID` column is kept; otherwise rows get IDs in order. A failed lookup keeps the original name and puts the reason in `Error`. Without `names.csv`, the program creates a 20-row sample input. It takes no arguments or settings.

Press Ctrl+C to stop and run it again to resume from `checkpoint.json`. Changing the input file starts a fresh run.

## License

[MIT](LICENSE)
