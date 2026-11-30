import asyncio
import logging
import random
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import aiohttp

from .errors import (
    NetworkError,
    ParseError,
    PermanentError,
    TransientError,
    classify_http_status,
)
from .parser import HTMLParser
from .queue import CrawlerQueue
from .rate_limiter import RateLimiter
from .retry import CircuitBreaker, RetryStrategy
from .robots_parser import RobotsParser
from .semaphore_manager import SemaphoreManager
from .storage import DataStorage

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENTS = [
    "AsyncCrawler/1.0 (+https://example.local/bot)",
    "Mozilla/5.0 (compatible; AsyncCrawler/1.0)",
    "AsyncCrawlerEdu/1.0",
]


class AsyncCrawler:
    def __init__(
        self,
        max_concurrent: int = 10,
        max_depth: int = 2,
        per_domain_limit: int = 3,
        requests_per_second: float = 1.0,
        rate_limit_per_domain: bool = True,
        respect_robots: bool = True,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        user_agent: str = "AsyncCrawler/1.0",
        rotate_user_agents: bool = False,
        user_agents: list[str] | None = None,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        backoff_base: float = 0.5,
        retry_strategy: RetryStrategy | None = None,
        connect_timeout: float = 10.0,
        sock_read_timeout: float = 20.0,
        total_timeout: float = 30.0,
        grow_timeouts_on_retry: bool = True,
        enable_circuit_breaker: bool = True,
        circuit_failure_threshold: int = 5,
        circuit_recovery_timeout: float = 30.0,
        storage: DataStorage | None = None,
        storage_batch_size: int = 1,
    ) -> None:
        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self.sem_manager = SemaphoreManager(max_concurrent, per_domain_limit)
        self.rate_limiter = RateLimiter(
            requests_per_second=requests_per_second,
            per_domain=rate_limit_per_domain,
        )
        self.robots = RobotsParser()
        self.respect_robots = respect_robots
        self.min_delay = min_delay
        self.jitter = jitter
        self.user_agent = user_agent
        self.rotate_user_agents = rotate_user_agents
        self.user_agents = user_agents or DEFAULT_USER_AGENTS

        self.connect_timeout = connect_timeout
        self.sock_read_timeout = sock_read_timeout
        self.total_timeout = total_timeout
        self.grow_timeouts_on_retry = grow_timeouts_on_retry
        self._attempt_timeout_scale = 1.0

        self.retry_strategy = retry_strategy or RetryStrategy(
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            base_delay=backoff_base,
            retry_on=[TransientError, NetworkError],
        )
        self.circuit_breaker = (
            CircuitBreaker(
                failure_threshold=circuit_failure_threshold,
                recovery_timeout=circuit_recovery_timeout,
            )
            if enable_circuit_breaker
            else None
        )

        self.session: aiohttp.ClientSession | None = None
        self.parser = HTMLParser()
        self.storage = storage
        self.storage_batch_size = max(1, storage_batch_size)
        self._storage_buffer: list[dict] = []

        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict] = {}
        self.url_depth: dict[str, int] = {}
        self.blocked_urls: list[str] = []
        self.fetch_errors: dict[str, str] = {}
        self.response_meta: dict[str, dict] = {}
        self._last_request_at: float | None = None
        self._observed_gaps: list[float] = []
        self._domain_locks: dict[str, asyncio.Lock] = {}
        self._domain_last_request: dict[str, float] = {}
        self._domain_meta_lock = asyncio.Lock()

    def _timeout(self) -> aiohttp.ClientTimeout:
        scale = self._attempt_timeout_scale if self.grow_timeouts_on_retry else 1.0
        return aiohttp.ClientTimeout(
            total=self.total_timeout * scale,
            connect=self.connect_timeout * scale,
            sock_read=self.sock_read_timeout * scale,
        )

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self.session is None or self.session.closed:
            connector = aiohttp.TCPConnector(limit=self.max_concurrent, ttl_dns_cache=300)
            self.session = aiohttp.ClientSession(
                timeout=self._timeout(),
                connector=connector,
                headers={"User-Agent": self.user_agent},
            )
            self.robots.set_session(self.session)
        return self.session

    def _pick_user_agent(self) -> str:
        if self.rotate_user_agents and self.user_agents:
            return random.choice(self.user_agents)
        return self.user_agent

    async def __aenter__(self) -> "AsyncCrawler":
        self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def close(self) -> None:
        await self._flush_storage()
        if self.storage is not None:
            try:
                await self.storage.close()
            except Exception as e:
                logger.warning("storage close error: %s", e)
        if self.session is not None and not self.session.closed:
            await self.session.close()
        self.session = None
        self.robots.set_session(None)

    def _to_storage_record(self, page: dict) -> dict:
        meta = dict(page.get("metadata") or {})
        return {
            "url": page.get("url") or "",
            "title": page.get("title") or "",
            "text": page.get("text") or "",
            "links": page.get("links") or [],
            "metadata": meta,
            "crawled_at": datetime.now(timezone.utc).isoformat(),
            "status_code": page.get("status_code") or meta.get("status_code") or 200,
            "content_type": page.get("content_type")
            or meta.get("content_type")
            or "text/html",
        }

    async def _persist_page(self, page: dict) -> None:
        if self.storage is None:
            return
        record = self._to_storage_record(page)
        if self.storage_batch_size <= 1:
            await self.storage.save_safe(record)
            return
        self._storage_buffer.append(record)
        if len(self._storage_buffer) >= self.storage_batch_size:
            await self._flush_storage()

    async def _flush_storage(self) -> None:
        if self.storage is None:
            return
        if self._storage_buffer:
            batch = self._storage_buffer
            self._storage_buffer = []
            for record in batch:
                await self.storage.save_safe(record)
        try:
            await self.storage.flush()
        except Exception as e:
            logger.warning("storage flush error: %s", e)

    async def _lock_for_domain(self, domain: str) -> asyncio.Lock:
        async with self._domain_meta_lock:
            if domain not in self._domain_locks:
                self._domain_locks[domain] = asyncio.Lock()
            return self._domain_locks[domain]

    async def _polite_wait(self, url: str, user_agent: str) -> bool:
        """
        Robots check + per-domain delay + rate limit.
        Serialized per domain so concurrent tasks cannot skip min_delay / Crawl-delay.
        Returns False if robots.txt forbids the URL.
        """
        domain = urlparse(url).netloc.lower()
        crawl_delay = 0.0
        if self.respect_robots:
            await self.robots.ensure_robots(url)
            if not self.robots.can_fetch(url, user_agent):
                if url not in self.blocked_urls:
                    self.blocked_urls.append(url)
                logger.info("blocked by robots.txt: %s", url)
                return False
            crawl_delay = self.robots.get_crawl_delay(user_agent, domain=domain)

        required_gap = max(self.min_delay, crawl_delay)
        if self.jitter > 0:
            required_gap += random.uniform(0.0, self.jitter)

        lock = await self._lock_for_domain(domain)
        async with lock:
            now = time.monotonic()
            last = self._domain_last_request.get(domain, 0.0)
            wait = required_gap - (now - last) if last > 0 else 0.0
            if wait > 0:
                await asyncio.sleep(wait)

            await self.rate_limiter.acquire(domain)

            now = time.monotonic()
            if self._last_request_at is not None:
                self._observed_gaps.append(now - self._last_request_at)
                self._observed_gaps = self._observed_gaps[-200:]
            self._last_request_at = now
            self._domain_last_request[domain] = now
        return True

    async def _fetch_once(self, url: str, user_agent: str | None = None) -> str:
        """Single attempt; raises classified crawler errors. Stores real HTTP meta."""
        if self.circuit_breaker is not None and not self.circuit_breaker.allow(url):
            raise TransientError(f"circuit open for {urlparse(url).netloc}", url=url)

        session = self._ensure_session()
        ua = user_agent or self._pick_user_agent()
        headers = {"User-Agent": ua}
        timeout = self._timeout()

        logger.info(
            "fetch attempt url=%s timeout_total=%.1f ua=%s",
            url,
            timeout.total or 0.0,
            ua,
        )
        try:
            async with session.get(url, headers=headers, timeout=timeout) as response:
                raw_ct = response.headers.get("Content-Type", "") or ""
                content_type = raw_ct.split(";", 1)[0].strip() or "application/octet-stream"
                self.response_meta[url] = {
                    "status_code": int(response.status),
                    "content_type": content_type,
                }
                if response.status >= 400:
                    body_preview = ""
                    try:
                        body_preview = (await response.text())[:200]
                    except Exception:
                        pass
                    err = classify_http_status(
                        response.status,
                        body_preview or response.reason or "",
                        url=url,
                    )
                    raise err
                text = await response.text()
                logger.info("ok %s status=%s (%s bytes)", url, response.status, len(text))
                if self.circuit_breaker is not None:
                    self.circuit_breaker.record_success(url)
                return text
        except (TransientError, PermanentError, NetworkError, ParseError):
            if self.circuit_breaker is not None:
                self.circuit_breaker.record_failure(url)
            raise
        except (asyncio.TimeoutError, TimeoutError) as e:
            if self.circuit_breaker is not None:
                self.circuit_breaker.record_failure(url)
            raise TransientError("timeout", url=url) from e
        except aiohttp.ClientError as e:
            if self.circuit_breaker is not None:
                self.circuit_breaker.record_failure(url)
            from .errors import classify_exception

            raise classify_exception(e, url=url) from e

    async def fetch_url(self, url: str) -> str:
        user_agent = self._pick_user_agent()
        self._attempt_timeout_scale = 1.0
        attempt_box = {"n": 0}

        async def _attempt(u: str) -> str:
            # Politeness on every attempt (including retries): robots, delay, rate limit
            if not await self._polite_wait(u, user_agent):
                raise PermanentError("blocked by robots.txt", url=u)
            attempt_box["n"] += 1
            if self.grow_timeouts_on_retry and attempt_box["n"] > 1:
                self._attempt_timeout_scale = 1.0 + 0.5 * (attempt_box["n"] - 1)
            async with self.sem_manager.limit(u):
                return await self._fetch_once(u, user_agent=user_agent)

        try:
            return await self.retry_strategy.execute_with_retry(_attempt, url)
        except (TransientError, PermanentError, NetworkError, ParseError) as e:
            msg = f"{type(e).__name__}: {e}"
            self.fetch_errors[url] = msg
            if url in self.blocked_urls or "blocked by robots.txt" in str(e):
                if url not in self.blocked_urls:
                    self.blocked_urls.append(url)
                logger.error("fetch blocked by robots url=%s", url)
                return ""
            if isinstance(e, PermanentError):
                self.failed_urls[url] = msg
            logger.error("fetch failed permanently url=%s err=%s", url, msg)
            return ""

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        tasks = [self.fetch_url(url) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        out: dict[str, str] = {}
        for i, url in enumerate(urls):
            result = results[i]
            if isinstance(result, Exception):
                logger.warning("unexpected %s %s: %s", url, type(result).__name__, result)
                out[url] = ""
            else:
                out[url] = result
        return out

    def _attach_http_meta(self, page: dict, url: str) -> dict:
        meta = self.response_meta.get(url) or {}
        status = meta.get("status_code")
        content_type = meta.get("content_type")
        if status is not None:
            page["status_code"] = int(status)
        if content_type:
            page["content_type"] = content_type
        page_meta = dict(page.get("metadata") or {})
        if status is not None:
            page_meta["status_code"] = int(status)
        if content_type:
            page_meta["content_type"] = content_type
        page["metadata"] = page_meta
        return page

    async def fetch_and_parse(self, url: str) -> dict:
        try:
            html = await self.fetch_url(url)
        except Exception as e:
            return self._attach_http_meta(self._empty_page(url, [f"fetch failed: {e}"]), url)

        if not html:
            errors = ["fetch failed"]
            if url in self.blocked_urls:
                errors = ["blocked by robots.txt"]
            elif url in self.fetch_errors:
                errors = [self.fetch_errors[url]]
            return self._attach_http_meta(self._empty_page(url, errors), url)

        try:
            page = await self.parser.parse_html(html, url)
            return self._attach_http_meta(page, url)
        except Exception as e:
            err = ParseError(str(e), url=url)
            self.retry_strategy.stats.record_error(err, url)
            logger.warning("parse error %s: %s", url, e)
            return self._attach_http_meta(self._empty_page(url, [f"ParseError: {e}"]), url)

    @staticmethod
    def _empty_page(url: str, errors: list[str]) -> dict:
        return {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {},
            "images": [],
            "headings": [],
            "tables": [],
            "lists": [],
            "errors": errors,
        }

    def _pages_budget_used(self) -> int:
        """Started pages: each visited URL counts (success, fail, or robots block)."""
        return len(self.visited_urls)

    def _allowed_url(
        self,
        url: str,
        allowed_hosts: set[str],
        same_domain_only: bool,
        exclude_patterns: list[str] | None,
        include_patterns: list[str] | None,
    ) -> bool:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return False
        if same_domain_only and parsed.netloc.lower() not in allowed_hosts:
            return False
        if exclude_patterns:
            for pattern in exclude_patterns:
                if re.search(pattern, url):
                    return False
        if include_patterns:
            if not any(re.search(pattern, url) for pattern in include_patterns):
                return False
        return True

    def get_politeness_stats(self) -> dict:
        rl = self.rate_limiter.get_stats()
        avg_gap = (
            sum(self._observed_gaps) / len(self._observed_gaps) if self._observed_gaps else 0.0
        )
        return {
            **rl,
            "avg_observed_gap_sec": round(avg_gap, 3),
            "blocked_by_robots": len(self.blocked_urls),
            "robots_domains_cached": self.robots.get_stats()["domains_cached"],
            "min_delay": self.min_delay,
            "jitter": self.jitter,
            "user_agent": self.user_agent,
        }

    def get_error_stats(self) -> dict:
        stats = self.retry_strategy.stats.get_stats()
        if self.circuit_breaker is not None:
            stats["circuit_breaker"] = self.circuit_breaker.get_stats()
        stats["fetch_errors"] = dict(self.fetch_errors)
        return stats

    def _print_progress(self, queue: CrawlerQueue, started_at: float) -> None:
        elapsed = max(time.perf_counter() - started_at, 0.001)
        done = len(self.processed_urls)
        speed = done / elapsed
        qstats = queue.get_stats()
        pstats = self.get_politeness_stats()
        estats = self.retry_strategy.stats.get_stats()
        print(
            f"[progress] done={done} queued={qstats['queued']} "
            f"failed={len(self.failed_urls)} blocked={pstats['blocked_by_robots']} "
            f"retries_ok={estats['successful_retries']} "
            f"active={self.sem_manager.active_tasks} "
            f"speed={speed:.2f} pages/s "
            f"req/s={pstats['current_req_per_sec']:.2f}"
        )

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        same_domain_only: bool = True,
        exclude_patterns: list[str] | None = None,
        include_patterns: list[str] | None = None,
    ) -> dict[str, dict]:
        self.visited_urls = set()
        self.failed_urls = {}
        self.processed_urls = {}
        self.url_depth = {}
        self.blocked_urls = []
        self.fetch_errors = {}
        self.response_meta = {}
        self._last_request_at = None
        self._observed_gaps = []
        self._domain_last_request = {}
        self._storage_buffer = []
        self.robots.blocked_count = 0

        queue = CrawlerQueue()
        allowed_hosts = {urlparse(u).netloc.lower() for u in start_urls}

        for url in start_urls:
            if queue.add_url(url, priority=10):
                self.url_depth[url] = 0

        started_at = time.perf_counter()
        in_flight: set[asyncio.Task] = set()

        async def process(url: str) -> None:
            # visited_urls already reserved when the task was scheduled (counts toward max_pages)
            depth = self.url_depth.get(url, 0)

            try:
                page = await self.fetch_and_parse(url)
                errors = page.get("errors") or []
                if "blocked by robots.txt" in errors:
                    # blocked_urls only — do not also put into failed_urls (stats double-count)
                    queue.mark_failed(url, "blocked by robots.txt")
                    return
                if errors:
                    err = "; ".join(errors)
                    self.failed_urls[url] = err
                    queue.mark_failed(url, err)
                    return

                self.processed_urls[url] = page
                queue.mark_processed(url)
                await self._persist_page(page)

                if depth >= self.max_depth:
                    return

                for link in page.get("links") or []:
                    if link in self.visited_urls:
                        continue
                    if not self._allowed_url(
                        link,
                        allowed_hosts,
                        same_domain_only,
                        exclude_patterns,
                        include_patterns,
                    ):
                        continue
                    next_depth = depth + 1
                    if next_depth > self.max_depth:
                        continue
                    priority = max(0, self.max_depth - next_depth)
                    added = queue.add_url(link, priority=priority)
                    if added:
                        self.url_depth[link] = next_depth
            except Exception as e:
                logger.warning("crawl error %s: %s", url, e)
                self.failed_urls[url] = str(e)
                queue.mark_failed(url, str(e))

        while self._pages_budget_used() < max_pages or in_flight:
            while (
                len(in_flight) < self.max_concurrent
                and self._pages_budget_used() < max_pages
            ):
                url = await queue.get_next()
                if url is None:
                    break
                if url in self.visited_urls:
                    continue
                # Reserve budget immediately so failures/blocks count toward max_pages
                self.visited_urls.add(url)
                task = asyncio.create_task(process(url))
                in_flight.add(task)
                task.add_done_callback(in_flight.discard)

            self._print_progress(queue, started_at)

            if in_flight:
                await asyncio.wait(in_flight, return_when=asyncio.FIRST_COMPLETED)
                continue

            stats = queue.get_stats()
            if stats["queued"] == 0 and stats["heap_size"] == 0:
                break
            await asyncio.sleep(0.05)

        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)

        await self._flush_storage()
        self._print_progress(queue, started_at)
        logger.info(
            "crawl finished: processed=%s failed=%s visited=%s blocked=%s errors=%s storage=%s",
            len(self.processed_urls),
            len(self.failed_urls),
            len(self.visited_urls),
            len(self.blocked_urls),
            self.get_error_stats()["errors_by_type"],
            None if self.storage is None else self.storage.get_stats(),
        )
        return self.processed_urls
