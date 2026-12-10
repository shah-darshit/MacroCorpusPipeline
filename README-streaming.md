# Why surveys were running out of memory

This note explains the failure on the VM and the change that fixes it. The output files are the same as before.

## What was going wrong

A survey such as CS or CA is one big text file from BLS: one line per value, already grouped by series id. The pipeline was copying every line into a second table (DuckDB) and then writing the JSONL output from that table.

That second table is another full copy of the file. CS alone is about 6 GB of values and tens of millions of series. The copy does not fit in a few gigabytes of RAM. DuckDB was also capped at about 60% of the VM (often around 4 GB). When the table filled that cap, the run died with an out-of-memory error that looked like "3.7 GB used of 4 GB".

Giving the VM more RAM only moves the same wall. Writing the second copy to disk instead of RAM still reads and writes every value an extra time, which is too slow at this size.

A smaller change on `codex/fix-ca-memory` only made the duplicate check cheaper. It still built the full table, so the VM still ran out of memory.

## What changed

The BLS file is already the table. The pipeline now reads it in order and writes each series out as it goes. It keeps only the series it is currently on (often a single value), then drops it.

- No observation table is loaded into memory.
- No second sorted copy of the values is written to disk.
- The files you already use are unchanged: `series/part-*.jsonl`, `observations/part-*.jsonl`, `labels/`, and `catalog.json`.
- One catalog that fails is still recorded, and the next catalog still runs.
- Downloads, resume, and the 429 wait behavior are unchanged.

At startup the log says:

```text
reading each series in order and writing it once; observations are not loaded into a table
```

Then the usual `[ca] start` and `[ca] ok series=... obs=...` lines.

## When one survey stops

BLS files are grouped by series id, then year, then period. The reader walks that order. If a file is not in that order, that survey is marked failed and the message names the file. The pipeline does not stop the rest of the run, and it does not fall back to building the second copy.

Normal BLS downloads are already in this order, so a full run should not hit that failure.

## What you do not need to do

You do not need a larger VM or `--memory-limit 16GB` for this problem. That flag is still accepted so old commands keep working, but it no longer sizes a table. Disk space is only the raw download plus the JSONL output, not a third copy of every value.
