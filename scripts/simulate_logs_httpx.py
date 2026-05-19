import argparse
import asyncio
import random
import statistics
import time
import uuid
from datetime import UTC, datetime

import httpx


LEVELS = ["INFO", "WARNING", "ERROR", "CRITICAL"]


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _make_log_payload(i: int, service_prefix: str) -> dict:
    # Keep the payload schema exactly matching FastAPI's LogEntryCreate.
    return {
        "service_name": f"{service_prefix}-{i % 20}",
        "level": random.choice(LEVELS),
        "message": f"simulated-log-{uuid.uuid4().hex}",
        "timestamp": _utc_now_iso(),
    }


async def _post_one(
    client: httpx.AsyncClient,
    url: str,
    payload: dict,
    timeout: float,
) -> tuple[bool, float, str]:
    started = time.perf_counter()
    try:
        resp = await client.post(url, json=payload, timeout=timeout)
        elapsed = time.perf_counter() - started
        if resp.status_code // 100 == 2:
            return True, elapsed, ""
        return False, elapsed, f"HTTP {resp.status_code}: {resp.text[:200]}"
    except Exception as exc:  # noqa: BLE001
        elapsed = time.perf_counter() - started
        return False, elapsed, repr(exc)


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    values_sorted = sorted(values)
    # Nearest-rank percentile.
    k = int(round((p / 100.0) * (len(values_sorted) - 1)))
    k = max(0, min(k, len(values_sorted) - 1))
    return values_sorted[k]


async def run_batches(
    *,
    base_url: str,
    batches: int,
    batch_size: int,
    concurrency: int,
    timeout: float,
    service_prefix: str,
) -> int:
    post_url = base_url.rstrip("/") + "/input_log"

    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )

    all_latencies: list[float] = []
    total_ok = 0
    total_fail = 0

    async with httpx.AsyncClient(limits=limits) as client:
        for batch_idx in range(batches):
            sem = asyncio.Semaphore(concurrency)
            tasks: list[asyncio.Task[tuple[bool, float, str]]] = []

            async def bounded_post(payload: dict) -> tuple[bool, float, str]:
                async with sem:
                    return await _post_one(client, post_url, payload, timeout)

            for i in range(batch_size):
                payload = _make_log_payload(i + batch_idx * batch_size, service_prefix)
                tasks.append(asyncio.create_task(bounded_post(payload)))

            batch_started = time.perf_counter()
            results = await asyncio.gather(*tasks)
            batch_elapsed = time.perf_counter() - batch_started

            ok = sum(1 for success, _, _ in results if success)
            fail = len(results) - ok
            total_ok += ok
            total_fail += fail

            latencies = [lat for _, lat, _ in results]
            all_latencies.extend(latencies)

            print(
                f"Batch {batch_idx + 1}/{batches}: "
                f"ok={ok} fail={fail} "
                f"elapsed={batch_elapsed:.2f}s "
                f"rps={len(results) / batch_elapsed:.1f}"
            )

            # Print up to 3 failure samples for quick debugging.
            if fail:
                printed = 0
                for success, _, err in results:
                    if success:
                        continue
                    print(f"  sample failure: {err}")
                    printed += 1
                    if printed >= 3:
                        break

    if all_latencies:
        mean_ms = statistics.mean(all_latencies) * 1000
        p50_ms = _percentile(all_latencies, 50) * 1000
        p95_ms = _percentile(all_latencies, 95) * 1000
        p99_ms = _percentile(all_latencies, 99) * 1000
    else:
        mean_ms = p50_ms = p95_ms = p99_ms = 0.0

    print(
        "\nSummary:\n"
        f"  total={total_ok + total_fail} ok={total_ok} fail={total_fail}\n"
        f"  latency_ms: mean={mean_ms:.1f} p50={p50_ms:.1f} p95={p95_ms:.1f} p99={p99_ms:.1f}"
    )

    return 0 if total_fail == 0 else 2


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Send log events to FastAPI /input_log using httpx (200 at a time)."
    )
    p.add_argument(
        "--url",
        default="http://localhost:8000",
        help="Base URL for the FastAPI service (default: http://localhost:8000)",
    )
    p.add_argument(
        "--batches",
        type=int,
        default=1,
        help="How many batches to run (default: 1)",
    )
    p.add_argument(
        "--batch-size",
        type=int,
        default=200,
        help="How many POSTs per batch (default: 200)",
    )
    p.add_argument(
        "--concurrency",
        type=int,
        default=200,
        help="Max in-flight POSTs (default: 200)",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Per-request timeout in seconds (default: 10)",
    )
    p.add_argument(
        "--service-prefix",
        default="sim",
        help="Prefix for service_name values (default: sim)",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if args.batches < 1:
        raise SystemExit("--batches must be >= 1")
    if args.batch_size < 1:
        raise SystemExit("--batch-size must be >= 1")
    if args.concurrency < 1:
        raise SystemExit("--concurrency must be >= 1")

    return asyncio.run(
        run_batches(
            base_url=args.url,
            batches=args.batches,
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            timeout=args.timeout,
            service_prefix=args.service_prefix,
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
