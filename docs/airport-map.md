# Airport flight map

This page is the picture of the 60-day airport history. The lake already holds the raw files and the gold Parquet. This stack does not rebuild those tables. It reads them, writes a small JSON snapshot, and serves a static page over HTTPS.

Merging the pull request does not create the bucket, does not start Glue, and does not publish the page. Two manual workflows do that, and only from the `main` branch after you type a confirm string.

The gold job that produces the Parquet is [airport-mega-job.md](airport-mega-job.md). The files it reads are described in [airport-mega-dataset.md](airport-mega-dataset.md).

## The words

**Amazon S3** stores objects (files) in a bucket. The lake bucket `ecom-737334244495-dev-lake` is the private copy of the raw NDJSON and the gold Parquet. The map bucket `ecom-737334244495-dev-airports-map` is a second private bucket. It holds the website and the JSON snapshot. It is not a public website endpoint.

**Block Public Access** is four switches on a bucket. All four are on. An anonymous request cannot read the map, even if someone guesses an object key.

**Amazon CloudFront** is the HTTPS front door. Viewers talk to CloudFront. CloudFront talks to S3. The browser never gets an S3 URL that works on its own.

**Origin Access Control (OAC)** is how CloudFront proves it is allowed to read a private bucket. CloudFront signs each origin request with Signature Version 4. The bucket policy allows `s3:GetObject` only when the caller is `cloudfront.amazonaws.com` and the request's source ARN is this distribution. A random client on the internet does not match that condition.

**A missing key is a 403, not a 404.** The distribution can read an object. It cannot list the bucket. S3 hides whether a missing key exists by answering 403. The page treats 403 and 404 the same: the export has not landed. It does not draw invented flights.

**AWS Glue** runs a program and then turns the computers off. **Glue 5.0** runs Spark 3.5. A **G.1X** worker is one DPU: 4 vCPU and 16 GB of memory. In `eu-north-1` this standard Spark job is **$0.44 per DPU-hour**. Glue counts the driver as one of the workers. Two workers means two DPUs.

**Parquet** is the columnar format under `gold/airports/`. **Snappy** is the compression. Athena and Spark can skip columns. A browser cannot scan those files at 60 frames a second, so the map does not try.

**The snapshot** is the serving copy: `data/manifest.json`, `data/airports.json`, and one `data/days/YYYY-MM-DD.json` per flight date. Each day file keeps about 1,500 flights, spread across the 24 hours, plus the day's KPIs, airport operations, and the busiest routes. A full day is about 100 KB, under the 300 KB ceiling that keeps playback smooth. The KPIs count every flight. The aircraft on the map are the sample.

## What is created

Account `737334244495`, region `eu-north-1` (Europe, Stockholm). CloudFront itself is global. The bucket and the Glue job are in Stockholm. The distribution uses price class `PriceClass_100`, which includes North America and Europe, so a viewer in Stockholm is served from Europe without paying for every edge in the world.

| Object | Name |
| --- | --- |
| Map bucket | `ecom-737334244495-dev-airports-map` |
| Export job | `ecom-737334244495-dev-airports-map-export` |
| Export role | `ecom-737334244495-dev-glue-airports-map` |
| State key | `ecommerce-data-platform/dev/airports-map.tfstate` |

The state bucket is the same one the lake uses (`ecom-737334244495-dev-tfstate`). The key is different. A plan of the lake, the catalog, or the mega airport job does not include this bucket, and a plan of this stack does not include the lake. You can apply them separately. Do not point this stack at the shared state key.

The module is [infra/modules/airports-map/main.tf](../infra/modules/airports-map/main.tf). The root that calls it is [infra/airports-map](../infra/airports-map/main.tf).

The role can read `raw/airports/reference/airports/*` and `gold/airports/*` on the lake. It can write `data/*` on the map bucket and can use `glue-temp/*` as Glue's scratch space. It cannot delete the JSON once written (`s3:PutObject` overwrites a key; `s3:DeleteObject` is not granted on `data/*`). It cannot write the lake.

## How the page is built

[apps/airports-map](../apps/airports-map/index.html) is three files: `index.html`, `styles.css`, and `app.js`. There is no bundler and no install step. The apply workflow copies those files to the bucket. Leaflet is loaded from cdnjs with a subresource integrity hash. The basemap is Esri's World Dark Gray canvas. CARTO's no-key dark tiles now draw an API-key watermark, so they are not used.

The canvas draws great-circle arcs and a small aircraft icon. The icon's nose follows the screen bearing of the arc. The clock is UTC. **1×** means one simulated minute per real second, so a full day lasts 24 minutes. **60×** plays the day in 24 seconds. The other speeds are 5× and 15×.

Colors:

| Letter | Meaning | Color |
| --- | --- | --- |
| `O` | On time (delay under 15 minutes) | cyan |
| `D` | Delayed | amber |
| `X` | Cancelled | rose |
| `V` | Diverted | red |
| `R` | Rerouted | purple |

Cancelled flights are not flown across the map. A diversion or a reroute still moves, along the route stored on the flight fact (the latest destination).

The hub list is every airport in `airports.json`, busiest first. Atlanta, Chicago O'Hare, and Dallas are the heavy ones in this dataset. Filtering to a hub keeps flights and arcs that touch that airport and flies the map there. The KPI strip stays the full day. The note under the controls shows that hub's departures and arrivals. Airborne is the count of aircraft currently drawn, which is the sample, not every flight in the Parquet file.

## How to run it

Do this after the gold Parquet exists for the dates you care about. The map job does not build gold. If `gold/airports/flight_facts/` is empty, the export fails in Glue and the page stays on the empty state.

1. Apply the stack. Actions → **Dev airports map** → Run workflow. Branch `main`. Confirm `apply-dev-airports-map`. This creates the bucket, the distribution, the job, and the role, copies the three site files, and prints the CloudFront URL. CloudFront takes several minutes to deploy. The page loads and shows the empty state, because nothing has written `data/manifest.json` yet.
2. Export the snapshot. Actions → **Dev airports map export** → Run workflow. Branch `main`. Confirm `export-dev-airports-map`. This starts `ecom-737334244495-dev-airports-map-export`, waits until Glue reports `SUCCEEDED`, and invalidates `/data/*`. Two G.1X workers. The job timeout is 30 minutes.
3. Open the CloudFront URL from the apply log. Hard-reload if you still see the empty state. A minute of cache plus the invalidation is what makes the new JSON show up.

Pull requests plan this stack and do not apply it. Any branch other than `main`, or any other confirm string, does not apply and does not start the job.

The workflows use the existing access-key secrets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. They set `force-skip-oidc: true`. They do not assume a role. If the apply fails while creating the role or the distribution, stop and report the error. Do not widen the caller's permissions and do not make the bucket public to "just see the page."

## What a day file contains

`data/days/YYYY-MM-DD.json`:

| Field | Meaning |
| --- | --- |
| `kpis` | Full-day flights, passengers, boarded, average delay, cancellations, cancellation rate, busiest hub |
| `airport_ops` | One row per airport: departures, arrivals, cancellations, average departure delay |
| `routes` | Busiest origin-destination pairs: `origin`, `dest`, `flights`, `passengers`, `boarded` |
| `flights` | Up to 1,500 compact rows |

A flight row is a list, in this order: flight number, airline, origin, destination, departure minute, arrival minute, delay minutes, status letter, aircraft type. Minutes are counted from 00:00 UTC on that flight date. An arrival after midnight is 1440 or more, and the playback still shows it after the clock wraps.

`data/manifest.json` lists `flight_dates` in order and a `summary` for the whole window: `total_flights`, `total_passengers`, `total_boarded`, `avg_delay_minutes`, `cancellation_rate`, `airport_count`, plus `exported_at_utc`.

`data/airports.json` is the reference list with `lat`, `lon`, and the departure and arrival totals across every exported day.

The pure Python that builds those documents is [pipelines/airports_map_export.py](../pipelines/airports_map_export.py). Tests call it without Spark. The Glue job is the same file. It imports Spark and boto3 only when it runs.

## Cost

These are estimates, the same way the gold job page estimates its own bill. They are not a measurement of a run you have not started.

| Piece | What you pay |
| --- | --- |
| Gold build, if you still need it | 10 G.1X workers for about 20 to 40 minutes is about **$1.50 to $3**. See [airport-mega-job.md](airport-mega-job.md). |
| Map export | 2 DPUs. Five minutes is about **$0.07**. Fifteen minutes is about **$0.22**. Formula: `DPUSeconds / 3600 * 0.44`. |
| S3 | The snapshot is on the order of 10 to 20 MB for all 60 days. Storage is noise next to the lake. |
| CloudFront | No hourly charge for the distribution. You pay for requests and bytes. A pitch audience is small. Price class 100 keeps the edge set to North America and Europe. |

Left off on purpose, because this is a free-plan account: a public bucket, AWS WAF, Shield Advanced, access logs, a custom domain, and a customer-managed KMS key. The managed CloudFront security-headers policy (HSTS, nosniff, frame options) is attached and has no extra charge. SSE-S3 (`AES256`) encrypts the bucket.

## What the buttons do not do

The site cannot start Glue. The Pipeline drawer is an explanation, not a control plane. Playback is local in the browser after the JSON has loaded.
