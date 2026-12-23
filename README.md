# Yetzika

Yetzika is a concurrent Rust web crawler that discovers links, extracts page text and metadata,
and writes one JSON object per page to a JSONL file.

## Run

```bash
cargo run --release
```

The default run crawls Hacker News, up to 100 pages, two links deep. To choose another target:

```bash
cargo run --release -- \
  --seed https://example.com \
  --output example.jsonl \
  --max-pages 250 \
  --max-depth 3 \
  --concurrency 12
```

Use `--same-host=false` to follow links to other hosts. Add additional permitted hosts with
`--allow-host example.org`.

## Output

Each line is a JSON object containing the URL, depth, HTTP status, content type, title,
description, canonical URL, language, normalized body text, discovered links, fetch time,
and any error.

## Options

Run `cargo run -- --help` for the full option list.