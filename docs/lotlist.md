# Lot list reader (FUTEC inspection machine)

`cmd/lotlist` is a second program in the gopub-edge image. It reads the
FUTEC inspection machine's `LotList.dat` and posts every new or changed lot
to EMQX as `kind=external_lot` with `source: "futec"`. gokafka-raw upserts
it into `production.external_lot`, with one row per lot. That table is
general: other lot sources can use it with their own `source` name. Only
fields every source has get a column, and FUTEC-specific fields go in
`data` (jsonb). It has no database
connection of its own.

## Why amended lots work

- Each lot is keyed on **ロット番号(ハード)** (`source_key`). The machine never
  changes this number for a lot, even when an operator renames it.
  保存番号 (`save_no`) is always `lot_key - 1`.
- The reader keeps a hash of every record it has sent
  (`$STATE_DIR/lotlist_sent.json`). When any record changes, for example a
  lot renamed weeks later or an end time being written, that lot is sent
  again. gokafka then updates the existing row and bumps its `revision`.
  Every version also stays in `telemetry_raw`.
- The lot number lives only in `production.external_lot`. Realtime data
  is matched to a lot by machine (`line_device_id`) and inspection time at
  query time, so a rename shows up everywhere without rewriting old rows.

## What is sent

```json
{"tenant_id": "...", "device_id": "<inspection machine>", "kind": "external_lot",
 "started_at": "2026-12-21T13:57:19.633", "ended_at": "2026-12-21T14:46:03.700",
 "output": {"source": "futec", "source_key": "11147",
   "lot_no_raw": "L-12637962  THIS JR NO USE E.A", "lot_no": "L-12637962", "lot_note": "THIS JR NO USE E.A",
   "model_name": "SDC220", "defect_count": 5, "line_device_id": "<optional>", "row_hash": "...",
   "data": {"lot_key": 11147, "save_no": 11146, "start_len_m": 0, "end_len_m": 14585,
            "rank_a": [2,0,0,0,0,0,0,0,0,3], "rank_b": [...], "records": 9, ...}}}
```

`ended_at` is left out while a lot is still being inspected. Times are the
machine's wall clock, and gokafka applies the tenant timezone.

## Current lot as readings (metric schema / realtime events)

With `LOTLIST_READINGS_DEVICE_ID` set, the newest lot (highest lot key) is
also posted as a plain readings post for that device, the same shape as
gopub-edge's PLC data. The keys then show up next to the PLC registers and
can be added to the metric schema and realtime events:

`futec_lot_no`, `futec_lot_no_raw`, `futec_model_name`, `futec_defect_count`,
`futec_records`, `futec_save_no`, `futec_end_len_m`, `futec_running` (1 while
inspecting, 0 once the end time is written).

It is sent on start-up and whenever the newest lot changes (new lot, rename,
counts, end time). An amendment to an older lot only updates
`production.external_lot`.

## File format

The layout is documented at the top of `internal/lotlist/dat.go`. It was
checked against a real file and its CSV export on 2026-12-21. The reader
refuses any header version other than 2, so a FUTEC software update can't
make it post garbage. A record that changes while it is being read, or has
a bad index or time, is skipped and retried on the next poll.

## Where to read it from

The live file is on the inspection PC's iSCSI drive. **Never mount that
iSCSI disk on the Pi.** It's NTFS, which can't be shared at block level, so
mounting it would risk corrupting the PC's drive. Use one of these instead:

1. Share the FUTEC folder from the inspection PC over SMB, read-only. This is live.
2. The NAS backup copy at `//192.100.0.245/NK3Data/FUTEC`, which is only
   as fresh as the backup.

See `docs/docker-compose.lotlist.yml` for the compose example.

## Env

| Var | Default | |
|---|---|---|
| `LOTLIST_PATH` | `/mnt/futec/LotList.dat` | |
| `LOTLIST_INTERVAL_S` | `5` | check interval |
| `LOTLIST_FULL_READ_MIN` | `10` | re-read even if the file time looks unchanged |
| `LOTLIST_DEVICE_ID` | required | inspection machine device id |
| `LOTLIST_LINE_DEVICE_ID` | — | gopub-edge machine on the same line |
| `LOTLIST_READINGS_DEVICE_ID` | — | also post the newest lot as readings for this device |
| `LOTLIST_READINGS_PREFIX` | `futec_` | key prefix for those readings |
| `TENANT_ID` | required | |
| `STATE_DIR` | `state` | sent-state file and outbox |
| `EMQX_*` | | same as gopub-edge (`EMQX_CLIENT_ID_PREFIX` defaults to `gopub-lotlist_publisher_`) |
