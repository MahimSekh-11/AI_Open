from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, AsyncIterator, Deque, Dict, List, Optional, Tuple

from app.config import get_settings
from app.services.geo import haversine_km

logger = logging.getLogger("tomato.store")

try:
    import redis.asyncio as aioredis
except ImportError:  # pragma: no cover
    aioredis = None


@dataclass
class RiderLocationRecord:
    rider_id: str
    lat: float
    lng: float
    heading: Optional[float]
    speed_mps: Optional[float]
    updated_at: float  # unix seconds
    distance_km: float = 0.0


class RateLimitResult:
    def __init__(self, allowed: bool, limit: int, remaining: int, reset_seconds: int) -> None:
        self.allowed = allowed
        self.limit = limit
        self.remaining = remaining
        self.reset_seconds = reset_seconds


_UNLOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


class RealtimeStore:
    """Unified hot state layer: Redis GEO/Queue/PubSub/Lock/RateLimit + In-Memory fallback.

    Production deployments use Redis for horizontally scalable:
      - O(log N) geospatial writes & radius queries (GEOADD / GEOSEARCH)
      - TTL-based automatic 60s rider offline detection (SET ... EX 60)
      - Async dispatch queue (RPUSH / BLPOP)
      - Multi-instance pub/sub fan-out for SSE & WebSocket tracking
      - Distributed per-order dispatch locking (SET NX PX + Lua compare-del)
      - Sliding-window rate limiting
    """

    GEO_KEY = "riders:geo"
    DISPATCH_QUEUE_KEY = "dispatch:queue"
    LOC_META_PREFIX = "rider:meta:"
    LOC_ALIVE_PREFIX = "rider:alive:"
    LOCK_PREFIX = "lock:dispatch:"
    CHANNEL_PREFIX = "order:events:"
    RATE_PREFIX = "ratelimit:"

    def __init__(self, redis_url: str | None = None, offline_seconds: int | None = None) -> None:
        settings = get_settings()
        self.redis_url = settings.redis_url if redis_url is None else redis_url
        self.offline_seconds = (
            settings.rider_offline_seconds if offline_seconds is None else offline_seconds
        )
        self.redis: Any = None
        self.backend_name = "memory"
        self.redis_version: tuple[int, int] = (0, 0)
        self._supports_geoadd = False
        self._supports_geosearch = False

        # In-memory fallback state
        self._mem_locations: Dict[str, RiderLocationRecord] = {}
        self._mem_queue: asyncio.Queue[str] = asyncio.Queue()
        self._mem_locks: Dict[str, asyncio.Lock] = {}
        self._mem_subscribers: Dict[str, List[asyncio.Queue[str]]] = defaultdict(list)
        self._mem_rate_buckets: Dict[str, Deque[float]] = defaultdict(deque)
        self._mem_last_db_flush: Dict[str, float] = {}
        self._lock_guard = asyncio.Lock()

        # Hot-path location write telemetry (answers "how location writes scale")
        self.location_pings_total: int = 0
        self.location_db_flushes_total: int = 0

    async def connect(self) -> None:
        if not self.redis_url or aioredis is None:
            self.backend_name = "memory"
            logger.info("RealtimeStore running with in-memory backend")
            return
        try:
            client = aioredis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_connect_timeout=2.0,
                socket_timeout=5.0,
                health_check_interval=30,
            )
            await client.ping()
            info = await client.info("server")
            ver_str = str(info.get("redis_version", "0.0"))
            parts = ver_str.split(".")
            major = int(parts[0]) if parts and parts[0].isdigit() else 0
            minor = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
            self.redis_version = (major, minor)
            self._supports_geoadd = self.redis_version >= (3, 2)
            self._supports_geosearch = self.redis_version >= (6, 2)
            self.redis = client
            self.backend_name = "redis"
            logger.info(
                "RealtimeStore connected to Redis %s at %s (geoadd=%s, geosearch=%s)",
                ver_str,
                self.redis_url,
                self._supports_geoadd,
                self._supports_geosearch,
            )
        except Exception as exc:
            logger.warning(
                "Redis unavailable (%s); falling back to in-memory GEO/Queue/PubSub store",
                exc,
            )
            self.redis = None
            self.backend_name = "memory"

    async def close(self) -> None:
        if self.redis is not None:
            await self.redis.aclose()
            self.redis = None

    def should_flush_location_to_db(self, rider_id: str, interval_seconds: float) -> bool:
        now = time.monotonic()
        last = self._mem_last_db_flush.get(rider_id)
        if last is None:
            # Flush first ping immediately so cold-start fallback coords exist,
            # then stagger subsequent flush timing per rider to avoid 100-rider DB spikes.
            self._mem_last_db_flush[rider_id] = now - (hash(rider_id) % max(1, int(interval_seconds * 0.5)))
            self.location_db_flushes_total += 1
            return True
        if now - last >= interval_seconds:
            self._mem_last_db_flush[rider_id] = now
            self.location_db_flushes_total += 1
            return True
        return False

    def location_telemetry(self) -> Dict[str, Any]:
        pings = self.location_pings_total
        flushes = self.location_db_flushes_total
        saved = max(0, pings - flushes)
        reduction_pct = round((saved / pings) * 100.0, 1) if pings > 0 else 0.0
        return {
            "pings_total": pings,
            "db_flushes_total": flushes,
            "sql_writes_avoided": saved,
            "sql_write_reduction_pct": reduction_pct,
        }

    # ------------------------------------------------------------------
    # Rider Locations (GEO + 60s Heartbeat TTL)
    # ------------------------------------------------------------------
    async def set_rider_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: Optional[float] = None,
        speed_mps: Optional[float] = None,
        updated_at: Optional[float] = None,
    ) -> RiderLocationRecord:
        ts = time.time() if updated_at is None else float(updated_at)
        record = RiderLocationRecord(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            heading=heading,
            speed_mps=speed_mps,
            updated_at=ts,
        )

        # Keep in-memory cache warm too (also used if Redis fails mid-flight)
        self.location_pings_total += 1
        self._mem_locations[rider_id] = record

        if self.redis is not None:
            try:
                meta_payload = json.dumps(
                    {
                        "rider_id": rider_id,
                        "lat": lat,
                        "lng": lng,
                        "heading": heading,
                        "speed_mps": speed_mps,
                        "updated_at": ts,
                    }
                )
                pipe = self.redis.pipeline(transaction=False)
                if self._supports_geoadd:
                    pipe.geoadd(self.GEO_KEY, (lng, lat, rider_id))
                else:
                    pipe.sadd("riders:index", rider_id)
                pipe.set(f"{self.LOC_META_PREFIX}{rider_id}", meta_payload, ex=max(300, self.offline_seconds * 5))
                pipe.set(f"{self.LOC_ALIVE_PREFIX}{rider_id}", str(ts), ex=self.offline_seconds)
                await pipe.execute()
            except Exception as exc:
                logger.warning("Redis set_rider_location error: %s", exc)
        return record

    async def get_rider_location(self, rider_id: str) -> Optional[RiderLocationRecord]:
        now = time.time()
        if self.redis is not None:
            try:
                raw = await self.redis.get(f"{self.LOC_META_PREFIX}{rider_id}")
                if raw:
                    data = json.loads(raw)
                    return RiderLocationRecord(
                        rider_id=data["rider_id"],
                        lat=float(data["lat"]),
                        lng=float(data["lng"]),
                        heading=data.get("heading"),
                        speed_mps=data.get("speed_mps"),
                        updated_at=float(data["updated_at"]),
                    )
            except Exception as exc:
                logger.warning("Redis get_rider_location error: %s", exc)

        rec = self._mem_locations.get(rider_id)
        if rec is None:
            return None
        # Also ignore very stale entries when checking via is_rider_online
        if now - rec.updated_at > max(3600, self.offline_seconds * 60):
            return None
        return rec

    async def is_rider_online(self, rider_id: str, now_ts: Optional[float] = None) -> bool:
        now = time.time() if now_ts is None else now_ts
        if self.redis is not None:
            try:
                alive = await self.redis.get(f"{self.LOC_ALIVE_PREFIX}{rider_id}")
                if alive is None:
                    return False
                try:
                    return (now - float(alive)) <= self.offline_seconds
                except ValueError:
                    return True
            except Exception as exc:
                logger.warning("Redis is_rider_online error: %s", exc)

        rec = self._mem_locations.get(rider_id)
        if rec is None:
            return False
        return (now - rec.updated_at) <= self.offline_seconds

    async def find_nearby_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        limit: int = 50,
    ) -> List[RiderLocationRecord]:
        """Return ONLINE riders within radius_km sorted nearest-first."""
        now = time.time()
        results: List[RiderLocationRecord] = []

        if self.redis is not None and self._supports_geoadd:
            try:
                if self._supports_geosearch:
                    raw_results = await self.redis.geosearch(
                        self.GEO_KEY,
                        longitude=lng,
                        latitude=lat,
                        radius=radius_km,
                        unit="km",
                        withdist=True,
                        withcoord=True,
                        sort="ASC",
                        count=max(limit * 2, 100),
                    )
                else:
                    # Redis 3.2 - 6.1 fallback
                    raw_results = await self.redis.georadius(
                        self.GEO_KEY,
                        lng,
                        lat,
                        radius_km,
                        unit="km",
                        withdist=True,
                        withcoord=True,
                        sort="ASC",
                        count=max(limit * 2, 100),
                    )
                if raw_results:
                    rider_ids = [item[0] for item in raw_results]
                    pipe = self.redis.pipeline(transaction=False)
                    for rid in rider_ids:
                        pipe.get(f"{self.LOC_ALIVE_PREFIX}{rid}")
                        pipe.get(f"{self.LOC_META_PREFIX}{rid}")
                    pipe_res = await pipe.execute()

                    for idx, item in enumerate(raw_results):
                        rid, dist_km, coords = item[0], float(item[1]), item[2]
                        alive_val = pipe_res[idx * 2]
                        meta_raw = pipe_res[idx * 2 + 1]
                        if alive_val is None:
                            continue
                        try:
                            last_ts = float(alive_val)
                        except ValueError:
                            last_ts = now
                        if (now - last_ts) > self.offline_seconds:
                            continue
                        heading = None
                        speed_mps = None
                        if meta_raw:
                            meta = json.loads(meta_raw)
                            heading = meta.get("heading")
                            speed_mps = meta.get("speed_mps")
                            last_ts = float(meta.get("updated_at", last_ts))
                        results.append(
                            RiderLocationRecord(
                                rider_id=rid,
                                lat=float(coords[1]),
                                lng=float(coords[0]),
                                heading=heading,
                                speed_mps=speed_mps,
                                updated_at=last_ts,
                                distance_km=round(dist_km, 4),
                            )
                        )
                        if len(results) >= limit:
                            break
                return results
            except Exception as exc:
                logger.warning("Redis geo query error, falling back to memory: %s", exc)

        # In-memory exact distance scan (also used seamlessly on Redis < 3.2)
        for rid, rec in list(self._mem_locations.items()):
            if (now - rec.updated_at) > self.offline_seconds:
                continue
            dist = haversine_km(lat, lng, rec.lat, rec.lng)
            if dist <= radius_km:
                results.append(
                    RiderLocationRecord(
                        rider_id=rid,
                        lat=rec.lat,
                        lng=rec.lng,
                        heading=rec.heading,
                        speed_mps=rec.speed_mps,
                        updated_at=rec.updated_at,
                        distance_km=round(dist, 4),
                    )
                )
        results.sort(key=lambda r: r.distance_km)
        return results[:limit]

    async def count_online_riders(self) -> int:
        now = time.time()
        if self.redis is not None:
            try:
                if self._supports_geoadd:
                    members = await self.redis.zrange(self.GEO_KEY, 0, -1)
                else:
                    members = list(await self.redis.smembers("riders:index"))
                if not members:
                    return 0
                pipe = self.redis.pipeline(transaction=False)
                for rid in members:
                    pipe.exists(f"{self.LOC_ALIVE_PREFIX}{rid}")
                checks = await pipe.execute()
                return sum(1 for x in checks if x)
            except Exception as exc:
                logger.warning("Redis count_online_riders error: %s", exc)

        return sum(
            1
            for rec in self._mem_locations.values()
            if (now - rec.updated_at) <= self.offline_seconds
        )

    async def mark_rider_stale_for_test(self, rider_id: str, age_seconds: float) -> None:
        """Helper used only by tests/diagnostics to simulate silence without sleeping 60s."""
        past_ts = time.time() - age_seconds
        if rider_id in self._mem_locations:
            self._mem_locations[rider_id].updated_at = past_ts
        if self.redis is not None:
            try:
                if age_seconds >= self.offline_seconds:
                    await self.redis.delete(f"{self.LOC_ALIVE_PREFIX}{rider_id}")
                else:
                    await self.redis.set(
                        f"{self.LOC_ALIVE_PREFIX}{rider_id}",
                        str(past_ts),
                        ex=max(1, int(self.offline_seconds - age_seconds)),
                    )
                raw = await self.redis.get(f"{self.LOC_META_PREFIX}{rider_id}")
                if raw:
                    meta = json.loads(raw)
                    meta["updated_at"] = past_ts
                    await self.redis.set(f"{self.LOC_META_PREFIX}{rider_id}", json.dumps(meta))
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Async Dispatch Queue
    # ------------------------------------------------------------------
    async def enqueue_dispatch(self, order_id: str, reason: str = "order_ready") -> None:
        payload = json.dumps({"order_id": order_id, "reason": reason, "ts": time.time()})
        if self.redis is not None:
            try:
                await self.redis.rpush(self.DISPATCH_QUEUE_KEY, payload)
                return
            except Exception as exc:
                logger.warning("Redis enqueue_dispatch error: %s", exc)
        await self._mem_queue.put(payload)

    async def dequeue_dispatch(self, timeout: float = 1.0) -> Optional[Dict[str, Any]]:
        if self.redis is not None:
            try:
                # Integer timeout guarantees compatibility with Redis < 6.0 (e.g. Windows Redis 3.x)
                int_timeout = max(1, int(round(timeout)))
                item = await self.redis.blpop(self.DISPATCH_QUEUE_KEY, timeout=int_timeout)
                if item is not None:
                    _, raw = item
                    return json.loads(raw)
                return None
            except Exception as exc:
                logger.warning("Redis dequeue_dispatch error: %s", exc)

        try:
            raw = await asyncio.wait_for(self._mem_queue.get(), timeout=timeout)
            return json.loads(raw)
        except asyncio.TimeoutError:
            return None

    async def queue_depth(self) -> int:
        if self.redis is not None:
            try:
                return int(await self.redis.llen(self.DISPATCH_QUEUE_KEY))
            except Exception:
                pass
        return self._mem_queue.qsize()

    # ------------------------------------------------------------------
    # Per-Order Dispatch Lock (defense-in-depth alongside DB atomic CAS)
    # ------------------------------------------------------------------
    async def acquire_order_lock(self, order_id: str, ttl_ms: int = 5000) -> Optional[str]:
        token = uuid.uuid4().hex
        if self.redis is not None:
            try:
                acquired = await self.redis.set(
                    f"{self.LOCK_PREFIX}{order_id}", token, nx=True, px=ttl_ms
                )
                return token if acquired else None
            except Exception as exc:
                logger.warning("Redis acquire_order_lock error: %s", exc)

        async with self._lock_guard:
            lock = self._mem_locks.setdefault(order_id, asyncio.Lock())
        if lock.locked():
            return None
        await lock.acquire()
        return token

    async def release_order_lock(self, order_id: str, token: Optional[str]) -> None:
        if not token:
            return
        if self.redis is not None:
            try:
                await self.redis.eval(_UNLOCK_LUA, 1, f"{self.LOCK_PREFIX}{order_id}", token)
                return
            except Exception as exc:
                logger.warning("Redis release_order_lock error: %s", exc)

        lock = self._mem_locks.get(order_id)
        if lock is not None and lock.locked():
            try:
                lock.release()
            except RuntimeError:
                pass

    # ------------------------------------------------------------------
    # Realtime Pub/Sub for SSE & WebSocket Tracking
    # ------------------------------------------------------------------
    async def publish_order_event(self, order_id: str, event: Dict[str, Any]) -> None:
        message = json.dumps(event, default=str)
        # Always fan out to local subscribers immediately for sub-ms delivery,
        # OR use Redis Pub/Sub across replicas.
        if self.redis is not None:
            try:
                await self.redis.publish(f"{self.CHANNEL_PREFIX}{order_id}", message)
                return
            except Exception as exc:
                logger.warning("Redis publish_order_event error: %s", exc)

        queues = list(self._mem_subscribers.get(order_id, []))
        for q in queues:
            try:
                q.put_nowait(message)
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    q.put_nowait(message)
                except Exception:
                    pass

    async def subscribe_order_events(
        self, order_id: str, keepalive_seconds: float = 15.0
    ) -> AsyncIterator[Optional[Dict[str, Any]]]:
        """Yield decoded event dicts, or None on keepalive timeout."""
        if self.redis is not None:
            pubsub = self.redis.pubsub()
            channel = f"{self.CHANNEL_PREFIX}{order_id}"
            await pubsub.subscribe(channel)
            try:
                while True:
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=keepalive_seconds
                    )
                    if msg is None:
                        yield None
                        continue
                    data = msg.get("data")
                    if isinstance(data, str):
                        try:
                            yield json.loads(data)
                        except json.JSONDecodeError:
                            continue
            finally:
                try:
                    await pubsub.unsubscribe(channel)
                    await pubsub.aclose()
                except Exception:
                    pass
            return

        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=256)
        self._mem_subscribers[order_id].append(queue)
        try:
            while True:
                try:
                    raw = await asyncio.wait_for(queue.get(), timeout=keepalive_seconds)
                    yield json.loads(raw)
                except asyncio.TimeoutError:
                    yield None
        finally:
            subs = self._mem_subscribers.get(order_id)
            if subs and queue in subs:
                subs.remove(queue)
                if not subs:
                    self._mem_subscribers.pop(order_id, None)

    # ------------------------------------------------------------------
    # Sliding-Window Rate Limiter (Bonus)
    # ------------------------------------------------------------------
    async def check_rate_limit(
        self, key: str, limit: int, window_seconds: int = 60
    ) -> RateLimitResult:
        now = time.time()
        window_start = now - window_seconds

        if self.redis is not None:
            try:
                redis_key = f"{self.RATE_PREFIX}{key}"
                member = f"{now}:{uuid.uuid4().hex[:8]}"
                pipe = self.redis.pipeline(transaction=True)
                pipe.zremrangebyscore(redis_key, 0, window_start)
                pipe.zadd(redis_key, {member: now})
                pipe.zcard(redis_key)
                pipe.expire(redis_key, window_seconds + 5)
                res = await pipe.execute()
                count = int(res[2])
                allowed = count <= limit
                if not allowed:
                    await self.redis.zrem(redis_key, member)
                remaining = max(0, limit - count)
                return RateLimitResult(
                    allowed=allowed,
                    limit=limit,
                    remaining=remaining,
                    reset_seconds=window_seconds,
                )
            except Exception as exc:
                logger.warning("Redis check_rate_limit error: %s", exc)

        bucket = self._mem_rate_buckets[key]
        while bucket and bucket[0] <= window_start:
            bucket.popleft()
        if len(bucket) >= limit:
            reset = max(1, int(window_seconds - (now - bucket[0])))
            return RateLimitResult(allowed=False, limit=limit, remaining=0, reset_seconds=reset)
        bucket.append(now)
        remaining = max(0, limit - len(bucket))
        return RateLimitResult(
            allowed=True, limit=limit, remaining=remaining, reset_seconds=window_seconds
        )


_default_store: RealtimeStore | None = None


def get_store() -> RealtimeStore:
    global _default_store
    if _default_store is None:
        _default_store = RealtimeStore()
    return _default_store


def set_store(store: RealtimeStore) -> None:
    global _default_store
    _default_store = store
