"""Watch the live Wikimedia stream through StreamClient + models.parse.

Uses the same settings as the ingestor (STREAM_URL, USER_AGENT, WIKI_FILTER, ...
from .env) but prints events instead of publishing them to Kafka.

    docker compose run --rm ingestor-watch        # runs until Ctrl+C
    docker compose run --rm ingestor-watch 20     # stop after 20 matching events
"""

import logging
import signal
import sys
import threading
import time
from collections import Counter

from ingestor.config import Settings
from ingestor.models import InvalidEvent, parse
from ingestor.stream import Backoff, StreamClient


def main(argv: list[str]) -> int:
    limit = int(argv[1]) if len(argv) > 1 else 0  # 0 = no limit
    settings = Settings()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(message)s")

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    wikis = settings.wikis
    print(f"stream:  {settings.stream_url}")
    print(f"filter:  {', '.join(sorted(wikis)) if wikis else 'all wikis'}")
    print(f"limit:   {limit or 'none, press Ctrl+C to stop'}\n")

    shown = skipped = canaries = invalid = 0
    by_wiki: Counter[str] = Counter()
    by_type: Counter[str] = Counter()
    start = time.monotonic()

    with StreamClient(
        url=str(settings.stream_url),
        user_agent=settings.user_agent,
        idle_timeout=settings.stream_idle_timeout,
        backoff=Backoff(initial=settings.backoff_initial, maximum=settings.backoff_max),
        stop=stop,
    ) as client:
        for sse in client.events():
            if sse.event != "message" or not sse.data:
                continue
            try:
                rc = parse(sse.data)
            except InvalidEvent as e:
                invalid += 1
                print(f"    INVALID (would go to the DLQ): {str(e)[:100]}")
                continue
            if rc is None:
                canaries += 1
                continue
            if wikis and rc.wiki not in wikis:
                skipped += 1
                continue

            shown += 1
            by_wiki[rc.wiki] += 1
            by_type[rc.type.value] += 1
            who = "bot " if rc.bot else "human"
            print(
                f"{shown:>5}  {rc.meta.dt:%H:%M:%S}  {rc.wiki:<14} {rc.type.value:<10} "
                f"{who}  {rc.title[:60]}"
            )
            if limit and shown >= limit:
                stop.set()

    elapsed = time.monotonic() - start
    print(f"\n{shown} shown, {skipped} other wikis skipped, {canaries} canaries skipped, "
          f"{invalid} invalid, in {elapsed:.1f}s")
    print("by type:", dict(by_type))
    print("by wiki:", dict(by_wiki.most_common()))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
