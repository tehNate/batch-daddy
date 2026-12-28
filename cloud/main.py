import asyncio
import base64
import threading
import time

import grpc
from grpc import aio
from fastapi import FastAPI

import batchdaddy_pb2 as pb2
import batchdaddy_pb2_grpc as pb2_grpc
import tracker
import documents
import projects

app = FastAPI(title="BatchDaddy Tracker + Relay")
tracker.init_db()
tracker.register_routes(app)


@app.on_event("startup")
def _start_background_workers():
    documents.start_background()
    projects.start_background()


class BatchDaddyServicer(pb2_grpc.BatchDaddyServicer):
    async def RegisterWorker(self, request, context):
        try:
            out = tracker.register_worker(tracker.RegisterIn(
                device_id=request.device_id or f"grpc-{int(time.time())}",
                device_name=request.device_name,
                device_secret="",
                npu=tracker.NPUIn(
                    chipset=request.npu.chipset,
                    driver=request.npu.driver,
                    api_level=request.npu.api_level,
                    compute_units=request.npu.compute_units,
                    max_memory_mb=request.npu.max_memory_mb,
                    supported_ops=list(request.npu.supported_ops),
                ),
                battery_pct=request.battery_pct,
                charging=request.charging,
                android_version=request.android_version,
            ), require_secret=False)
        except Exception as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        print(f"[REGISTER] {out['worker_id']} — {request.device_name} ({request.npu.chipset})")
        return pb2.RegisterResponse(
            worker_id=out["worker_id"], api_token=out["api_token"], heartbeat_interval_s=30
        )

    async def Heartbeat(self, request_iterator, context):
        async for hb in request_iterator:
            try:
                tracker.heartbeat(tracker.HeartbeatIn(
                    worker_id=hb.worker_id,
                    battery_pct=hb.battery_pct,
                    charging=hb.charging,
                    cpu_load=hb.cpu_load,
                    npu_load=hb.npu_load,
                    memory_used_mb=hb.memory_used_mb,
                    status=pb2.HeartbeatRequest.Status.Name(hb.status),
                ), allow_legacy=True)
            except Exception as e:
                print("[HEARTBEAT]", hb.worker_id, e)
            yield pb2.HeartbeatResponse(acknowledged=True, backoff_s=30)

    async def SubmitJob(self, request, context):
        try:
            out = tracker.create_job(tracker.JobIn(
                job_name=request.job_name,
                job_type=pb2.JobType.Name(request.job_type),
                input_b64=base64.b64encode(request.input_data).decode(),
                payload_b64=base64.b64encode(request.payload).decode(),
                target_workers=request.target_workers,
                priority=request.priority,
                submitter="grpc",
            ))
        except Exception as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        print(f"[JOB] {out['job_id']} — {request.job_name} ({out['total_tasks']} tasks)")
        return pb2.JobSubmitResponse(
            job_id=out["job_id"], accepted=True, estimated_workers=out["estimated_workers"]
        )

    async def PullTask(self, request, context):
        try:
            task = tracker.next_task(request.worker_id, allow_legacy=True)
        except Exception as e:
            await context.abort(grpc.StatusCode.NOT_FOUND, str(e))
        if not task:
            return
        yield pb2.Task(
            job_id=task["job_id"],
            task_id=task["task_id"],
            payload=base64.b64decode(task["payload_b64"] or ""),
            input_data=base64.b64decode(task["input_b64"] or ""),
            timeout_s=task["timeout_s"],
            priority=task["priority"],
        )

    async def PushResult(self, request_iterator, context):
        final = None
        chunks = []
        async for chunk in request_iterator:
            chunks.append(chunk.data)
            if chunk.final:
                final = chunk
        if not final:
            return pb2.ResultAck(received=True, job_complete=False)
        try:
            out = tracker.complete_task(tracker.ResultIn(
                worker_id=final.worker_id,
                job_id=final.job_id,
                task_id=final.task_id,
                data_b64=base64.b64encode(b"".join(chunks)).decode(),
                compute_time_ms=final.compute_time_ms,
                error=final.error,
            ), allow_legacy=True)
        except Exception as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        return pb2.ResultAck(received=True, job_complete=out["job_complete"])

    async def GetJobStatus(self, request, context):
        job = tracker.get_job(request.job_id)
        if not job:
            await context.abort(grpc.StatusCode.NOT_FOUND, "Job not found")
        state_map = {"QUEUED": 0, "DISPATCHING": 1, "PROCESSING": 2, "COMPLETE": 3, "FAILED": 4}
        return pb2.JobStatusResponse(
            job_id=request.job_id,
            state=state_map.get(job["state"], 0),
            total_tasks=job.get("total_tasks", 0),
            completed=job.get("completed", 0),
            failed=job.get("failed", 0),
            workers_assigned=len(tracker.list_workers()),
        )


@app.get("/health")
def legacy_health():
    return {"status": "ok", "service": "batchdaddy-cloud", "tracker": tracker.summary()}


@app.get("/workers")
def legacy_workers():
    return tracker.list_workers()


@app.get("/jobs")
def legacy_jobs():
    return tracker.list_jobs()


async def serve_grpc():
    server = aio.server()
    pb2_grpc.add_BatchDaddyServicer_to_server(BatchDaddyServicer(), server)
    server.add_insecure_port("[::]:50051")
    print("[gRPC] Server on :50051")
    await server.start()
    await server.wait_for_termination()


def start_rest():
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="info")


if __name__ == "__main__":
    threading.Thread(target=start_rest, daemon=True).start()
    asyncio.run(serve_grpc())
