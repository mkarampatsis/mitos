# DigiGov services to MongoDB

This weekly job downloads the complete DigiGov services index, fetches the extended record for each ID, stores the current record in MongoDB, and writes an audit event for each new, changed, or removed procedure.

## Setup

Requires Python 3.10+ and MongoDB.

```sh
python -m venv .venv
. .venv/bin/activate                 # Windows: .venv\Scripts\activate
python -m pip install requests pymongo
```

Configure the environment before running:

```sh
export MONGODB_URI='mongodb://localhost:27017'
export MONGODB_DATABASE='digigov'
python sync_digigov_services.py
```

PowerShell equivalent:

```powershell
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DATABASE = 'digigov'
python .\sync_digigov_services.py
```

The job reads `/services?page=N&limit=1000`, following `next_page` until the index is complete, then calls `/services-extended/{id}` for each record. It stores current records in `services` keyed by `service_id`. The extended API payload and the index row (including localized titles) are kept together. `service_changes` holds append-only events with UTC timestamp, event type, status, run ID, hashes, and old/new data where applicable.

Existing records are marked `sync_status: "deleted"` if absent from a complete index. They remain in MongoDB for history. A failed index/detail request aborts the run before deletion detection; records already processed may have been updated, and a subsequent successful run reconciles the state.

## Schedule weekly with cron

Keep credentials in a protected environment file or the host's secret manager. Example at 03:15 every Monday (edit paths and account):

```cron
15 3 * * 1 cd /opt/digigov-sync && MONGODB_URI='mongodb://localhost:27017' /opt/digigov-sync/.venv/bin/python sync_digigov_services.py >> /var/log/digigov-sync.log 2>&1
```

Environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `DIGIGOV_API_BASE` | `https://api.digigov.grnet.gr/v1` | API base URL |
| `DIGIGOV_PAGE_LIMIT` | `1000` | Page size |
| `DIGIGOV_DETAIL_DELAY` | `0.05` | Seconds between detail requests |
| `DIGIGOV_TIMEOUT` | `30` | Per-request timeout |
| `MONGODB_URI` | `mongodb://localhost:27017` | MongoDB connection string |
| `MONGODB_DATABASE` | `digigov` | Database |
| `MONGODB_SERVICES_COLLECTION` | `services` | Current records collection |
| `MONGODB_CHANGES_COLLECTION` | `service_changes` | Change audit collection |
| `LOG_LEVEL` | `INFO` | Python log level |

The endpoint's live response could not be inspected from this environment, so the script accepts the common direct-object and `{ "data": ... }` detail response shapes. Confirm the actual extended response envelope against your API access before first production scheduling.
