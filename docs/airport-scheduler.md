# Daily airport scheduler

This page is the paused daily path. One operating day is generated into the raw lake, then the existing gold job builds that same day. Nothing here runs because a pull request merged. You apply it by hand, you start one test execution by hand, and the clock stays off until you turn the schedule on.

The raw files and the gold job are already described in [airport-landing.md](airport-landing.md), [airport-mega-dataset.md](airport-mega-dataset.md), and [airport-mega-job.md](airport-mega-job.md). This page is the clock and the two-step run.

## The words

**Operating date** is the UTC calendar day of the flights, `YYYY-MM-DD`. It is the folder name `dt=2026-06-01` in raw and the folder name `flight_date=2026-06-01` in gold. A check-in the evening before still belongs to that flight's day.

**Yesterday UTC** is the day before today's UTC date. The generator job uses that when you start the job itself with `--operating_date auto` or you omit the argument. The state machine does not pass the word `auto`. It picks a date first and hands that exact string to both jobs.

**Execution start time** is the UTC timestamp Step Functions records when a run begins, for example `2026-12-13T00:00:04.120Z`. The state machine takes the characters before `T`. At 00:00 UTC that date is the new UTC day, not yesterday. A schedule that fires at 00:00 UTC on 13 December therefore builds 13 December.

**AWS Glue** runs a saved program and then turns the computers off. This pipeline uses two jobs.

The **generator** is `ecom-737334244495-dev-airports-generate-day`. It is a **Python shell** job: Glue version 3.0, Python 3.9, `pythonshell`, **1.0 DPU**. A DPU here is one small computer with 16 GB of memory. One mega day is about 480 MB of NDJSON. That fits on this computer. It is not the Spark job. Spark is the gold job.

Python shell does not put a `.zip` from `--extra-py-files` on the import path. On Python 3.9 that argument accepts a `.whl`, not a `.zip`. The generator therefore downloads `glue-scripts/airports_generate_day_lib.zip`, which its role can already read, and imports `pipelines` from that zip. The library uses the standard library. `boto3` is already on the Python shell runtime.

The **gold job** is the one that already exists, `ecom-737334244495-dev-airports-mega-gold`. It is Glue 5.0 Spark, worker type **G.1X**, **5 workers**. The state machine asks for those 5 workers on every run, with `--days 1` and `--skew_mode aqe`. One G.1X worker is one DPU. The price recorded for that Spark job in `eu-north-1` is on the gold job page.

**AWS Step Functions** is a state machine. You draw the steps in JSON (Amazon States Language). This one is a **Standard** state machine, which can wait for a Glue job that runs for many minutes. An Express state machine would stop at five minutes, which is too short for the gold job. The name is `ecom-737334244495-dev-airports-daily-pipeline`.

**`.sync`** means the state does not finish when Glue accepts the job. It finishes when that job run succeeds or fails. The resource is `arn:aws:states:::glue:startJobRun.sync`. Step Functions polls `glue:GetJobRun`. It can also hear the completion event. Either way, the next state does not start until the first job is done.

**Amazon EventBridge Scheduler** is a clock. It starts the state machine. It is not the EventBridge bus in the streaming module, and it is not an EventBridge rule with a schedule expression. Scheduler is the service AWS gives you for cron, including a disabled state and a retry policy on the start call. The schedule name is `ecom-737334244495-dev-airports-daily`. The expression is `cron(0 0 * * ? *)`, which is 00:00 UTC every day. 00:00 UTC is 02:00 in Africa/Cairo. The flexible window is off, so it does not slide the start by a few minutes.

**DISABLED** means the schedule exists and does not fire. Terraform creates it that way. `schedule_enabled` defaults to false. You turn it on later with the same workflow.

**Partition projection** is Athena inventing the date folders from table properties. The airport tables now use `2026-04-01,NOW+1DAY`. `NOW+1DAY` means through tomorrow. A new day's folder is queryable as soon as the files exist. There is still no crawler and no `MSCK REPAIR TABLE`.

**SSE-S3** is server-side encryption with an S3-managed key (`AES256`). Every object this job uploads asks for it. Every S3 call also sets `ExpectedBucketOwner` to `737334244495`, so a wrong-account bucket is rejected.

## What one run does

The state machine accepts an optional input:

```json
{"operating_date": "2026-06-01"}
```

If that field is missing, or it is not a `20YY-MM-DD` string, the machine sets:

```text
States.ArrayGetItem(States.StringSplit($$.Execution.StartTime, 'T'), 0)
```

That is the UTC date of the execution. The Scheduler target sends `{}`, so the daily run uses this rule.

The resolved string is stored as `operating_date` before either job starts.

1. **GenerateRawDay** starts `ecom-737334244495-dev-airports-generate-day` with `--operating_date` set to that string. The result is stored under `$.generate`, so `operating_date` is still there afterwards. Transient Glue errors are retried up to three times, with a 60 second gap that doubles.
2. **BuildGoldDay** starts `ecom-737334244495-dev-airports-mega-gold` with `--start_date` set to the same string, `--days` `1`, `--skew_mode` `aqe`, worker type `G.1X`, and 5 workers. Same retry rule.

Both jobs therefore read and write one date, and it is the same date.

The generator deletes only these four prefixes, then uploads the new parts:

```text
s3://ecom-737334244495-dev-lake/raw/airports/passenger_events/dt=YYYY-MM-DD/
s3://ecom-737334244495-dev-lake/raw/airports/flight_events/dt=YYYY-MM-DD/
s3://ecom-737334244495-dev-lake/raw/airports/fuel_records/dt=YYYY-MM-DD/
s3://ecom-737334244495-dev-lake/raw/airports/weather_reports/dt=YYYY-MM-DD/
```

It does not delete reference data, another day, `gold/`, or the orders prefixes. The gold job then overwrites only that `flight_date` in the six gold tables. Other dates stay.

A direct run of the generator, outside the state machine, still treats `auto` as yesterday UTC. Use that only when you start the Glue job yourself. The state machine never passes `auto`, because it cannot read the generator's clock back out of Glue, and the gold job has to be given the date as text.

Dates before `2026-04-01` are rejected. A single day on or after that date is allowed, through ten years from the start. A multi-day gold run or a multi-day landing upload still stops at `2026-05-30`. Days inside `2026-04-01` through `2026-05-30` stay byte-for-byte the same as the original 60-day generator.

## The roles

Three roles. Each trust policy allows one service, and only from this account, and only for this resource's ARN.

| Role | Who assumes it | What it can do |
| --- | --- | --- |
| `ecom-737334244495-dev-glue-airports-gen-day` | `glue.amazonaws.com`, for the generator job | List and write only `raw/airports/<stream>/dt=*`. Read only its own script and zip. Write its own Python shell log groups. |
| `ecom-737334244495-dev-airports-daily-sfn` | `states.amazonaws.com`, for this state machine | `glue:StartJobRun`, `GetJobRun`, `GetJobRuns`, and `BatchStopJobRun` on the two job ARNs. EventBridge `PutRule`, `PutTargets`, and `DescribeRule` on the Glue `.sync` rule. Write this state machine's log group. |
| `ecom-737334244495-dev-airports-daily-sched` | `scheduler.amazonaws.com`, for this schedule | `states:StartExecution` on this state machine only. |

The generator cannot write gold. The state machine cannot read the lake. The schedule cannot start any other state machine. There is no OIDC provider and no crawler.

The scheduler role trusts `scheduler.amazonaws.com` for this account and for the `default` schedule group (`arn:aws:scheduler:eu-north-1:737334244495:schedule-group/default`). `CreateSchedule` checks that trust before the schedule exists, so the source ARN is the group, not the schedule name. The role can still start only `ecom-737334244495-dev-airports-daily-pipeline`.

GitHub Actions uses the existing IAM user secrets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with `force-skip-oidc: true`.

## What you pay attention to before a run

Glue bills DPU-hours. The generator is 1 DPU for however long the Python shell runs. The gold job is 5 DPUs for however long Spark runs. A one-day gold run is the same shape as the first test on the gold job page. Scheduler starts one execution a day, which is inside the Scheduler free tier (14 million invocations a month). A successful state machine uses a handful of state transitions. The Standard free tier is 4,000 state transitions a month.

CloudWatch keeps the state machine logs for 14 days under `/aws/vendedlogs/states/ecom-737334244495-dev-airports-daily-pipeline`.

Do not run this apply at the same time as another dev apply. They share one state file.

## Apply it, still paused

The first apply left this module in state, so the committed dev tfvars keep `enable_airport_scheduler` true. Other applies then leave those resources in place. `schedule_enabled` stays false, so the schedule stays DISABLED.

1. Merge the pull request. Merging does not apply.
2. On the `main` branch, open **Actions → Dev airports scheduler → Run workflow**.
3. Type the confirm string `apply-dev-airports-scheduler`.
4. Leave `schedule_enabled` as `false`.
5. Run it. The plan must show the scheduler resources and an in-place update of the airport tables' projection range to `2026-04-01,NOW+1DAY`. It must not replace the lake bucket. If the apply fails on IAM, stop and report the error. Do not widen the caller and do not edit the role to `*`.

After that apply, the schedule exists and its state is `DISABLED`. The state machine exists and has not run.

A pull request runs the same plan with `schedule_enabled=false` and never applies.

## Run one day by hand

1. On `main`, open **Actions → Dev airports scheduler run → Run workflow**.
2. Type `start-dev-airports-daily`.
3. Leave `operating_date` empty to use the execution's UTC date, or set one day such as `2026-06-01`.
4. Wait. The workflow polls until the execution is `SUCCEEDED`, `FAILED`, `TIMED_OUT`, or `ABORTED`.

An empty date and a typed date both go through the same two states. The typed date is the string both jobs receive. The empty date becomes the execution date before the first job starts.

Logs, all in `eu-north-1`:

| Where | Log group |
| --- | --- |
| Generator | `/aws-glue/python-jobs/output` and `/aws-glue/python-jobs/error` |
| Gold job | `/aws-glue/jobs` |
| State machine | `/aws/vendedlogs/states/ecom-737334244495-dev-airports-daily-pipeline` |

Then, in the Athena workgroup `ecom-737334244495-dev-airports`, filter one day:

```sql
SELECT dt, count(*) AS rows
FROM raw_airport_passenger_events
WHERE dt = '2026-06-01'
GROUP BY dt;
```

Use the date you actually ran. A query without `dt` or `flight_date` plans every projected day. The 5 GiB workgroup cap will cancel a wide scan.

## Turn the daily clock on

When one manual execution looks right:

1. Open **Actions → Dev airports scheduler** again, on `main`.
2. Type `apply-dev-airports-scheduler`.
3. Set `schedule_enabled` to `true`.

That updates the schedule from `DISABLED` to `ENABLED`. The next 00:00 UTC start (02:00 Cairo) sends `{}`, so the state machine uses that execution's UTC date for both jobs.

To pause it again, run the same workflow with `schedule_enabled` false. The resources stay. The clock stops.
