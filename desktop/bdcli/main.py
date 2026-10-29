"""
Batch Daddy Desktop CLI — submit compute jobs to your phone fleet.

Usage:
  bdcli submit --name "matmul" --type tensor --workers 4 payload.bin input.bin
  bdcli workers
  bdcli jobs
"""
import click, json, os, sys, grpc, uuid
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import batchdaddy_pb2 as pb2
import batchdaddy_pb2_grpc as pb2_grpc

CLOUD_HOST = os.getenv("BD_CLOUD", "localhost:50051")

def cloud_stub():
    chan = grpc.insecure_channel(CLOUD_HOST)
    return pb2_grpc.BatchDaddyStub(chan)


@click.group()
def cli():
    """Batch Daddy — distribute compute to your phone NPU fleet."""


@cli.command()
@click.option("--host", default=CLOUD_HOST, help="Cloud relay address")
def workers(host):
    """List registered workers."""
    import urllib.request, json
    rest_host = host.replace(":50051", ":8001")
    url = f"http://{rest_host}/workers"
    try:
        resp = urllib.request.urlopen(url, timeout=5)
        data = json.loads(resp.read())
        if not data:
            click.echo("No workers registered.")
            return
        click.echo(f"{'ID':<10} {'NAME':<24} {'CHIPSET':<24} {'STATUS':<12} {'BATTERY':<8}")
        click.echo("-" * 80)
        for w in data:
            click.echo(f"{w['id']:<10} {w['name']:<24} {w['chipset']:<24} {w['status']:<12} {w['battery']:<8}%")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@cli.command()
@click.option("--host", default=CLOUD_HOST, help="Cloud relay address")
def jobs(host):
    """List submitted jobs."""
    import urllib.request, json
    rest_host = host.replace(":50051", ":8001")
    url = f"http://{rest_host}/jobs"
    try:
        resp = urllib.request.urlopen(url, timeout=5)
        data = json.loads(resp.read())
        if not data:
            click.echo("No jobs submitted.")
            return
        click.echo(f"{'JOB ID':<10} {'NAME':<24} {'STATE':<14} {'TASKS':<10}")
        click.echo("-" * 60)
        for j in data:
            click.echo(f"{j['id']:<10} {j['name']:<24} {j['state']:<14} {j['tasks']:<10}")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@cli.command()
@click.option("--name", required=True, help="Job name")
@click.option("--type", "job_type", default="tensor", type=click.Choice(["tensor", "model", "custom"]))
@click.option("--workers", default=0, type=int, help="Target worker count (0 = auto)")
@click.option("--priority", default=50, type=int, help="Priority 0-100")
@click.argument("payload_file", type=click.Path(exists=True))
@click.argument("input_file", type=click.Path(exists=True))
def submit(name, job_type, workers, priority, payload_file, input_file):
    """Submit a compute job. PAYLOAD_FILE is the model/binary, INPUT_FILE is batch data."""
    type_map = {"tensor": pb2.TENSOR_MATMUL, "model": pb2.MODEL_INFERENCE, "custom": pb2.CUSTOM_BINARY}
    with open(payload_file, "rb") as f:
        payload = f.read()
    with open(input_file, "rb") as f:
        input_data = f.read()

    stub = cloud_stub()
    resp = stub.SubmitJob(pb2.JobSubmitRequest(
        job_name=name,
        job_type=type_map[job_type],
        payload=payload,
        input_data=input_data,
        target_workers=workers,
        priority=priority,
    ))
    click.echo(f"Job submitted: {resp.job_id}")
    click.echo(f"  Accepted: {resp.accepted}")
    click.echo(f"  Estimated workers: {resp.estimated_workers}")


@cli.command()
@click.argument("job_id")
@click.option("--host", default=CLOUD_HOST, help="Cloud relay address")
def status(job_id, host):
    """Check job status."""
    stub = cloud_stub()
    try:
        resp = stub.GetJobStatus(pb2.JobStatusRequest(job_id=job_id))
        state_names = ["QUEUED", "DISPATCHING", "PROCESSING", "COMPLETE", "FAILED"]
        click.echo(f"Job:     {resp.job_id}")
        click.echo(f"State:   {state_names[resp.state]}")
        click.echo(f"Tasks:   {resp.completed}/{resp.total_tasks}")
        click.echo(f"Workers: {resp.workers_assigned}")
    except grpc.RpcError as e:
        click.echo(f"Error: {e.details()}", err=True)


if __name__ == "__main__":
    cli()
