# Apache Spark for Brokoli

Run applications and SQL on [Apache Spark](https://spark.apache.org) as steps of a
[Brokoli](https://github.com/Tnsor-Labs/brokoli) pipeline. The step starts the work, waits for it, and
fails with Spark's own reason when it fails.

- **Nothing to install on your workers.** The plugin is one small program that speaks HTTP. It needs
  no `spark-submit`, no Java and no Hadoop.
- **A long job costs nothing while it runs.** The step asks Brokoli to call it again later, so it
  holds no process and no place among the running steps, and it survives a restart of the server.
- **An application is started once.** Its id belongs to the attempt. If an answer is lost, or the
  machine that started it, the step asks for the same application again and goes on with it.
- **Nothing is left behind.** When a run is cancelled, or a step fails or times out, its application
  is stopped.

Spark has no API of its own to submit to, so the plugin goes through a server in front of it:

| | [Apache Kyuubi](https://kyuubi.apache.org) | [Apache Livy](https://livy.apache.org) |
|---|---|---|
| Applications, `spark_job` | yes | yes |
| SQL, `spark_sql` | yes | no: it returns only the first rows of a query |
| Tested with | 1.13.0, Spark 3.5.9 | 0.9.0, Spark 3.5.9 |

Needs Brokoli 0.34.2 or later, and for the examples Python SDK 0.15 or TypeScript SDK 0.4.

- [Install](#install)
- [Connect](#connect)
- [Run an application](#run-an-application)
- [Run SQL](#run-sql)
- [How a step waits, retries and stops](#how-a-step-waits-retries-and-stops)
- [When something is wrong](#when-something-is-wrong)
- [Work on the plugin](#work-on-the-plugin)

## Install

Install it on the server, and on every worker that runs whole pipelines:

```bash
brokoli plugins install spark --from community
```

The package comes from the [community catalog](https://github.com/Tnsor-Labs/brokoli-community-plugins),
which builds it from this repository. To install one that you built yourself:

```bash
scripts/package.sh linux/amd64
brokoli plugins install dist/spark-0.1.0.bkg
```

The node types are `spark_job` and `spark_sql`.

## Connect

Save a connection of the type `generic` with the address of the server, and say in its extra which
one it is:

```python
from brokoli import Client

Client.from_env().save_connection(
    "spark",
    "generic",
    host="https://kyuubi.example.com",
    port=10099,
    login="etl",
    password="...",
    extra={"api": "kyuubi"},
)
```

```typescript
import { Client } from "@tnsor-labs/brokoli";

const client = await Client.fromEnv();
await client.saveConnection("spark", {
  type: "generic",
  host: "https://kyuubi.example.com",
  port: 10099,
  login: "etl",
  password: "...",
  extra: { api: "kyuubi" },
});
```

| Field | |
|---|---|
| Host | `https://` unless you write `http://`. A path in front of the API is kept. |
| Port | 10099 for Kyuubi and 8998 for Livy, unless you set it |
| Login, Password | sent as HTTP basic authentication, if set |
| Extra | `api`: `kyuubi` or `livy`. `headers`: an object of headers to send with each request, such as a token for a gateway. |

Kyuubi has to serve its REST API: `kyuubi.frontend.protocols` contains `REST`, as it does by default.
If several Kyuubi servers are behind one address, a SQL session lives on one of them, so the balancer
has to send a client to the same one each time.

## Run an application

The file is a jar or a Python file at an address that the Spark cluster can read, such as `s3a://`,
`hdfs://`, or a path on its machines.

```python
from brokoli import Pipeline, plugin

with Pipeline("daily-sessions", schedule="0 3 * * *") as pipeline:
    plugin(
        "Sessionize the clicks",
        "spark_job",
        kind="action",
        config={
            "conn_id": "spark",
            "file": "s3a://jobs/clicks.jar",
            "entry_class": "com.example.Sessionize",
            "args": ["--day", "${interval.start|date:YYYY-MM-DD}"],
            "conf": {"spark.executor.instances": 8, "spark.executor.memory": "4g"},
            "timeout": 7200,
        },
    )
```

```typescript
import { Pipeline } from "@tnsor-labs/brokoli";

const pipeline = new Pipeline("daily-sessions", { schedule: "0 3 * * *" });
pipeline.plugin("Sessionize the clicks", "spark_job", {
  kind: "action",
  config: {
    conn_id: "spark",
    file: "s3a://jobs/clicks.py",
    args: ["--day", "${interval.start|date:YYYY-MM-DD}"],
    py_files: ["s3a://jobs/shared.zip"],
    timeout: 7200,
  },
});
```

| Setting | |
|---|---|
| `conn_id` | the saved connection |
| `file` | the jar, or the Python file if it ends in `.py` |
| `entry_class` | the class with `main`. A jar needs it. |
| `args` | the arguments, as a list |
| `conf` | settings of Spark for the application, such as `spark.executor.memory` or `spark.yarn.queue` |
| `jars`, `py_files`, `files` | lists of more jars, Python files and other files for it |
| `name` | what it is called in Spark. The id of the step, such as `sessionize_the_clicks_1`, unless you set it. |

The output is one row with `id`, `app_id`, `name` and `state`.

## Run SQL

The statements run one after another in one session, so each sees the temporary views and settings of
those before it. The rows of the last statement are the output of the step.

```python
from brokoli import Pipeline, plugin, sink_db

with Pipeline("daily-orders", schedule="0 3 * * *") as pipeline:
    totals = plugin(
        "Load and count the orders",
        "spark_sql",
        kind="action",
        config={
            "conn_id": "spark",
            "sql": """
                INSERT OVERWRITE lake.orders PARTITION (day = '${interval.start|date:YYYY-MM-DD}')
                SELECT id, amount FROM lake.raw_orders WHERE day = '${interval.start|date:YYYY-MM-DD}';

                SELECT day, COUNT(*) AS orders, SUM(amount) AS amount FROM lake.orders GROUP BY day;
            """,
        },
    )
    sink_db("Save the totals", totals, conn_id="warehouse", table="order_totals", mode="overwrite")
```

| Setting | |
|---|---|
| `conn_id` | the saved connection, to Kyuubi |
| `sql` | one statement or more, with semicolons between them |
| `conf` | settings of Kyuubi and Spark for the session |

**Values.** Numbers, booleans, dates and texts arrive as they are, a `DECIMAL` as its exact text, and
arrays, maps and structs as JSON. `NaN` is the text `NaN`, since JSON has no such number. A `BINARY`
column fails the step, because Kyuubi's REST API damages it: select `base64(column)` or `hex(column)`.

**Many rows.** Kyuubi collects the result in the memory of the Spark driver. Set
`kyuubi.operation.incremental.collect` to `true` in `conf` for a large one, or write it to a table and
read it from there.

## How a step waits, retries and stops

- A step looks at its work for the first five seconds, and then every 2 to 30 seconds, less often the
  longer it takes.
- The `timeout` in the config of the step, in seconds, counts from its start and is 30 minutes unless
  you set it. **Set it for work that takes longer.**
- If the server does not answer while the work goes on, the step waits for it to come back.
- A retry (`max_retries`) runs the whole application or script again. Write with `INSERT OVERWRITE`
  or `MERGE` if a part of the rows may be there already.
- A page of rows that is lost on the way fails the step. Kyuubi gives a page once, so to go on would
  leave rows out.

## When something is wrong

| Message | What to do |
|---|---|
| `... does not say which server it leads to` | Set `api` to `kyuubi` or `livy` in the extra of the connection. |
| `... answers without TLS: write http:// in front of the host` | The server speaks plain HTTP. Put `http://` in the host of the connection. |
| `the application ended as ERROR: ...` | The reason is from the log of the driver, and the log of the step has its last lines. In cluster mode the driver runs elsewhere: its log is where `app_id` leads. |
| `... does not know the application ... any more` | The server was restarted without a store for its state, or forgot the ended application before the step looked again. Livy keeps it for ten minutes (`livy.server.session.state-retain.sec`). |
| `the session of the script is closed` | Kyuubi was restarted. The step starts again if it has `max_retries`. |
| The step waits, and the application has long ended | Kyuubi follows applications on YARN and Kubernetes, and those with the master `local`. It cannot see one on a standalone cluster, whose batch stays `PENDING`. Use Livy there. |

A setting that does not exist, or a value that cannot be right, is reported when the pipeline is
validated, before anything runs.

## Work on the plugin

```bash
go vet ./... && go test ./...        # with a small imitation of the servers
eval "$(scripts/spark.sh start)"     # Kyuubi and Livy with Spark, in Docker
go test ./... && scripts/spark.sh stop
```

What a step needs that starts something elsewhere, waits for it and stops it is in
[brokoli-plugin-go](https://github.com/Tnsor-Labs/brokoli-plugin-go). `internal/spark` has the two steps
and the two servers. The protocol is described in Brokoli's
[community plugins](https://github.com/Tnsor-Labs/brokoli/blob/main/docs/community-plugins.md).

## License

[Apache-2.0](LICENSE)
