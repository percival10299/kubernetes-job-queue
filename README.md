# MySQL job queue

The API accepts text jobs, and a worker claims one queued job, computes its
SHA-256 hash, and stores the result.

## Setup

Run a local, disposable MySQL instance (the passwords below are for this demo
only):

```sh
docker run -d --name job-queue-demo \
  -e MYSQL_ROOT_PASSWORD=demo-root-password \
  -e MYSQL_DATABASE=job_queue \
  -e MYSQL_USER=worker \
  -e MYSQL_PASSWORD=demo-worker-password \
  -p 127.0.0.1:33067:3306 mysql:8.4
```

Once MySQL is ready, create the table:

```sh
docker exec -i job-queue-demo mysql -uworker -pdemo-worker-password job_queue < schema.sql
export MYSQL_DSN='worker:demo-worker-password@tcp(127.0.0.1:33067)/job_queue'
```

If upgrading a database created with the earlier schema, back it up and run
`migration_add_payload_result.sql` once instead of `schema.sql`:

```sh
docker exec -i job-queue-demo mysql -uworker -pdemo-worker-password job_queue < migration_add_payload_result.sql
```

Existing rows receive an empty payload and retain their status and owner.
MySQL DDL is not transactional, so check the schema before retrying a failed
migration.

For a database that already has `payload` and `result` but not lease columns,
stop all old workers and run the following migration once:

```sh
docker exec -i job-queue-demo mysql -uworker -pdemo-worker-password job_queue < migration_add_leases.sql
```

Run both migrations, in order, when upgrading the original schema. Existing
`running` jobs are treated as expired first attempts and can be reclaimed.
Back up the database first; MySQL DDL is not transactional.

## Submit and process a job

Start the API in a terminal:

```sh
export MYSQL_DSN='worker:demo-worker-password@tcp(127.0.0.1:33067)/job_queue'
go run ./cmd/api
```

In another terminal, submit a job, run a worker, and retrieve the result:

```sh
export MYSQL_DSN='worker:demo-worker-password@tcp(127.0.0.1:33067)/job_queue'
curl -sS -H 'Content-Type: application/json' \
  -d '{"text":"hello"}' http://127.0.0.1:8080/jobs
go build -o worker .
./worker --id worker-a
curl -sS http://127.0.0.1:8080/jobs/1
printf 'hello' | shasum -a 256
```

`POST /jobs` returns `202 Accepted` and a JSON `id`. Replace `1` in the GET
request with that ID; on an empty database it will be `1`. The GET response
contains `status` and, once available, `result`. Workers process the first
queued job, so older queued jobs are processed first.

The API listens on `127.0.0.1:8080` by default; use `--addr` to change it. It
has no authentication and is intended for local use.

A worker claims a job transactionally with a fresh token and a 30-second
lease, then computes the result after committing. Completion requires the
current token and an unexpired lease according to MySQL's clock. Jobs can
execute more than once, but an expired worker cannot publish its result.
Claims count as attempts; after three expired attempts, periodic cleanup marks
the job `failed`. Cleanup runs while a polling worker is alive, including
while that worker is processing another job. The current SHA-256 task has no
lease renewal; tasks that outlast the lease cannot complete.
Workers require MySQL's `SYSDATE` to advance during a statement (the default);
they refuse to start if `sysdate-is-now` is enabled. This prevents a statement
blocked on a database lock from completing a lease after it expires.
MySQL deadlock errors are retried a bounded number of times; other database
errors are returned immediately.

The CLI processes one job by default. Run it continuously with
`./worker --id worker-a --poll=2s`. The optional `--processing-delay` flag is
for demonstrating a worker crash before completion.

## Kubernetes and image publishing

The image contains both the API and worker binaries. The GitHub Actions
workflow runs integration tests on pull requests and pushes to `main`; after
the tests pass on `main`, it publishes multi-architecture `latest` and
commit-SHA tags to GHCR. A private package requires registry credentials in
the cluster.

For a disposable local kind cluster, create the demo namespace, Secret, and
schema ConfigMap, then deploy MySQL, one API, and two workers:

```sh
kind create cluster --name job-queue-demo
kubectl apply -f k8s/namespace.yaml
kubectl -n job-queue-demo create secret generic job-queue-db \
  --from-literal=root-password=demo-root-password \
  --from-literal=password=demo-worker-password \
  --from-literal=dsn='worker:demo-worker-password@tcp(mysql:3306)/job_queue'
kubectl -n job-queue-demo create configmap job-queue-schema --from-file=schema.sql
kubectl apply -f k8s/mysql.yaml -f k8s/api.yaml -f k8s/worker.yaml
kubectl -n job-queue-demo rollout status deployment/mysql
kubectl -n job-queue-demo rollout status deployment/queue-api
kubectl -n job-queue-demo rollout status deployment/queue-worker
kubectl -n job-queue-demo port-forward service/queue-api 8080:8080
```

These are demo credentials, not production secrets. MySQL stores data in a
PersistentVolumeClaim; its initialization script runs only for a new volume.
For local development without a published image, build and load the image,
then switch both deployments to it:

```sh
docker build -t job-queue-demo:local .
kind load docker-image job-queue-demo:local --name job-queue-demo
kubectl -n job-queue-demo set image deployment/queue-api api=job-queue-demo:local
kubectl -n job-queue-demo set image deployment/queue-worker worker=job-queue-demo:local
```

To observe recovery, temporarily add `--processing-delay=12s` to the worker
Deployment arguments, submit a job, inspect its `claimed_by` in MySQL, and
delete that worker Pod. A surviving worker reclaims it after the 30-second
lease expires. Remove the demonstration delay afterward.

## Integration tests

The tests create and drop uniquely named databases; they do not modify the demo
`job_queue` database. Supply a DSN for a disposable MySQL server with
`CREATE DATABASE` and `DROP DATABASE` privileges. For the container above:

```sh
export MYSQL_TEST_DSN='root:demo-root-password@tcp(127.0.0.1:33067)/'
go test -race -count=1 -v ./...
```

The tests cover submission, processing and retrieval, one job against two
worker processes, ten jobs against twelve worker processes, rollback, expired
lease fencing, reclaiming, retry exhaustion, and periodic cleanup.
Without `MYSQL_TEST_DSN`, the integration tests are skipped. The pull request
workflow runs them against a MySQL service.
