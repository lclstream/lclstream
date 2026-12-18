#!/usr/bin/env python3

import time
from typing import Annotated, Optional, List, Tuple, Dict, Any
from collections.abc import Iterator, Callable
from pathlib import Path
import asyncio
import json
import os
import sys
import signal
import socket
import logging
from urllib.parse import urlparse

import stream
import typer
import zmq
import yaml
from certified import Certified
import aiohttp

from .zmqsock import puller, pusher
from .stream_utils import clock
from .stream_tar import write_tar

from lclstream import __version__

logger = logging.getLogger(__name__)
app = typer.Typer()

TimingOpt = Annotated[
    Optional[str],
    typer.Option(help="Write timing records (JSON lines) to this FILE, '-' for stderr, "
                      "or tcp://HOST:PORT/RUN to send them to benchmarks/scripts/collector.py.",
                 envvar="LCLSTREAM_TIMING"),
]

def open_timing(target: Optional[str], src: str) -> Callable[..., None]:
    """ Return emit(ev, **fields), which writes one JSON line per call.

    Does nothing if target is None.  Timestamps are time.time() on this
    host; the clock offset is measured separately (clockskew.py).
    If a collector can't be reached, records go to timing.SRC.HOST.jsonl.
    A failing sink is dropped so it never interrupts the transfer.
    """
    if not target:
        return lambda ev, **kw: None
    host = socket.gethostname()
    if target == "-":
        f: Any = sys.stderr
    elif target.startswith("tcp://"):
        u = urlparse(target)
        try:
            sock = socket.create_connection((u.hostname, u.port), timeout=5)
            sock.settimeout(None)
            f = sock.makefile("w", buffering=1)
            f.write(json.dumps({"op": "log", "run": u.path.strip("/"),
                                "src": src, "host": host}) + "\n")
        except OSError as e:
            fallback = f"timing.{src}.{host}.jsonl"
            logger.warning("Timing collector unavailable (%s); writing %s", e, fallback)
            f = open(fallback, "a")
    else:
        f = open(target, "a")

    def emit(ev: str, **kw: Any) -> None:
        nonlocal f
        if f is None:
            return
        rec = {"ts": time.time(), "host": host, "src": src, "ev": ev, **kw}
        try:
            f.write(json.dumps(rec) + "\n")
            f.flush()
        except OSError:
            f = None
    return emit

@stream.stream
def print_timing(inp: Iterator[Any], emit: Callable[..., None], ev: str,
                 window: Optional[float] = None) -> Iterator[Any]:
    """ Pass messages through, emitting cumulative-count increments.

    One `ev` record ("rx" or "tx") per `window` seconds (default 0.1, or the
    LCLSTREAM_TIMING_WINDOW environment variable; use ~0.001 for runs that
    last under a second): bytes and messages
    seen since the last record.  ts is the arrival time of the last message
    in the window.  Items are bytes, or ints (sizes, as pusher yields).
    A "start" record is written when the stream begins and a "stop"
    record, with its outcome, when it ends.
    """
    if window is None:
        window = float(os.environ.get("LCLSTREAM_TIMING_WINDOW", "0.1"))
    emit("start")
    n = nbytes = 0
    t0 = last = 0.0
    status = "ok"
    try:
        for x in inp:
            last = time.time()
            if n == 0:
                t0 = last
            n += 1
            nbytes += x if isinstance(x, int) else len(x)
            if last - t0 >= window:
                emit(ev, ts=last, t0=t0, bytes=nbytes, n=n)
                n = nbytes = 0
            yield x
    except GeneratorExit:
        status = "closed"
        raise
    except BaseException as e:
        status = f"error:{type(e).__name__}"
        raise
    finally:
        if n:
            emit(ev, ts=last, t0=t0, bytes=nbytes, n=n)
        emit("stop", status=status)

def readfile(fname: Path) -> bytes:
    return fname.read_bytes()

@app.command()
def pull(listen: Annotated[
            Optional[str],
            typer.Option("--listen", "-l", help="Address to listen at (URL format)."),
        ] = None,
        dial: Annotated[
            Optional[str],
            typer.Option("--dial", "-d", help="Address to dial (URL format)."),
        ] = None,
        ndial: Annotated[
            Optional[int],
            typer.Option("--ndial", "-n", help="Number of parallel connections to open (dial only)."),
        ] = None,
        names: Annotated[
            str,
            typer.Option(help="Naming scheme for output files (must contain a single numeric format specifier like %d or %x)"),
        ] = "%05d.h5",
        quiet: Annotated[
            bool,
            typer.Option("--quiet", "-q", help="Quiet. Don't output to stderr."),
        ] = False,
        verbose: int = typer.Option(0, "--verbose", "-v", count=True),
        timing: TimingOpt = None,
    ) -> None:
    """
    Pull data from an open zmq stream, printing as
    a tarfile format to stdout.

    Use --ndial to open multiple parallel connections and saturate the link:

      lclstream pull -d tcp://host:42001 -n 8
    """
    if verbose == 1:
        logging.basicConfig(stream=sys.stderr, level=logging.INFO)
    elif verbose != 0:
        logging.basicConfig(stream=sys.stderr, level=logging.DEBUG)

    assert (dial is None) != (listen is None), "Use either --dial or --listen to specify an address."

    if listen is not None:
        assert ndial is None or ndial == 0, "Invalid ndial for listening mode"
        addr = listen
        ndial = 0
    else:
        assert dial is not None
        addr = dial
        if ndial is None:
            ndial = 1

    emit = open_timing(timing, "consumer")
    inp = puller(addr, ndial) >> print_timing(emit, "rx")
    if not quiet: # add a display?
        inp >>= display_sz

    status = "ok"
    try:
        inp >> write_tar(sys.stdout, names)
    except BaseException as e:
        status = f"error:{type(e).__name__}"
        raise
    finally:
        emit("exit", status=status)

# TODO tee to a Sink:
#@stream
#def tee(inp: Iterator[A], f: Sink[A]) -> Iterator[A]:

@app.command()
def push(names: Annotated[
            List[Path],
            typer.Argument(help="File paths."),
        ],
        addr: Annotated[str,
            typer.Option(help="Address to dial/listen at (URL format)."),
        ] = "tcp://127.0.0.1:3030",
        ndial: Annotated[
            int,
            typer.Option("--ndial", "-n", help="Dial-out to address if >0."),
        ] = 0,
        verbose: int = typer.Option(0, "--verbose", "-v", count=True),
        timing: TimingOpt = None,
    ) -> None:
    """ Push a list of files to an zmq stream.
    Used to replay a data transmission.
    """
    if verbose == 1:
        logging.basicConfig(stream=sys.stderr, level=logging.INFO)
    elif verbose != 0:
        logging.basicConfig(stream=sys.stderr, level=logging.DEBUG)
    
    emit = open_timing(timing, "producer")
    messages = names >> stream.map(readfile) \
                     >> display_sz \
                     >> pusher(addr, ndial) \
                     >> print_timing(emit, "tx") \
                     >> clock()
    # run the stream
    status = "ok"
    try:
        final = messages >> stream.last()
    except BaseException as e:
        status = f"error:{type(e).__name__}"
        raise
    finally:
        # Wait for the lingering socket to hand off queued messages.
        zmq.Context.instance().term()
        emit("exit", status=status)
    # {'count': 0, 'size': 0, 'wait': 0, 'time': time.time()}
    if final['wait'] == 0: # prevent divide by zero exception [sic]
        final['wait'] = -1
    logger.info(f"Sent {final['count']} messages in {final['wait']} seconds: {final['size']/final['wait']/1024**2} MB/sec.")


@stream.stream
def display_sz(inp: Iterator[bytes]) -> Iterator[bytes]:
    # Note - it's also possible to write this as a composition
    # of stream operators...
    #yield from (inp >> a >> b)
    items = {'count': 0,
             'wait': 0.0,
             'size': 0
            }
    t0 = time.time() # to time the wait for input data
    for i, x in enumerate(inp):
        t1 = time.time()
        sz = len(x)
        items['count'] += 1
        items['wait'] += t1-t0
        items['size'] += sz
        if i % 10 == 9:
            logger.info(f"At {items['count']}, {items['wait']} seconds: {items['size']/items['wait']/1024**2} MB/sec.")
        yield x
        t0 = time.time()

"""
    try:
        final = stats >> stream.last(-1)
    except IndexError:
        final = items
    # {'count': 0, 'size': 0, 'wait': 0, 'time': time.time()}
    if final:
        print(f"Received {final['count']} messages in {final['wait']} seconds: {final['size']/final['wait']/1024**2} MB/sec.", file=sys.stderr)
    else:
        print("Stream completed with no data.", file=sys.stderr)
"""

@app.command()
def get(config: Annotated[
            Path,
            typer.Argument(help="LCLStreamer configuration file (json or yaml format)"),
        ],
        server: Annotated[
            str,
            typer.Option(help="API server name (Certified URL format)."),
        ] = "https://sdfdtn003.slac.stanford.edu:4433",
        ndial: Annotated[
            int,
            typer.Option(help="Number of parallel PULL connections."),
        ] = 16,
        mtls: Annotated[
            bool,
            typer.Option(help="Authenticate via certified mTLS."),
        ] = False,
        verbose: int = typer.Option(0, "--verbose", "-v", count=True),
        timing: TimingOpt = None,
    ) -> None:
    """
    Request a data stream from LCLStreamer-API
    and write the contents as a tarfile to stdout.
    """
    if verbose == 1:
        logging.basicConfig(stream=sys.stderr, level=logging.INFO)
    elif verbose != 0:
        logging.basicConfig(stream=sys.stderr, level=logging.DEBUG)

    if config.suffix == ".yml" or config.suffix == ".yaml":
        cfg = yaml.safe_load( config.read_text() )
    else:
        cfg = json.loads( config.read_text() )
    logger.debug("Requesting lclstreamer: %s", json.dumps(cfg, indent=2))

    # ask lclstream-api politely for data
    if mtls:
        cert = Certified()
    else:
        cert = aiohttp # type: ignore[assignment]
    headers = { "user-agent": f"lclstream/{__version__}",
                "Accept": "application/json" }

    async def request_data() -> Tuple[bool, Dict[str,Any]]:
        async with cert.ClientSession(
                        base_url = server,
                        headers = headers,
                    ) as cli:
            resp = await cli.post("/v1/transfers", json=cfg)
            ans = await resp.json()
        return resp.status, ans

    async def cancel_transfer(tid: str) -> None:
        async with cert.ClientSession(
                        base_url = server,
                        headers = headers,
                    ) as cli:
            await cli.delete(f"/v1/transfers/{tid}")

    status, ans = asyncio.run(request_data())

    # parse response from server
    url: str = ans.get("url", "")
    tid: str = ans.get("id", "")
    if status//100 != 2:
        logger.error("Unable to download stream.\n  %d: %s", status, ans)
        sys.exit(1)
    logger.info("Received %s", json.dumps(ans, indent=2))

    def kill_transfer(sig, frame):
        nonlocal tid
        if tid != "":
            asyncio.run(cancel_transfer(tid))
        sys.exit(1)

    if url == "":
        logger.error("No URL in response.")
        kill_transfer(None, None)

    signal.signal(signal.SIGINT, kill_transfer)
    signal.signal(signal.SIGPIPE, kill_transfer)
    signal.signal(signal.SIGTERM, kill_transfer)

    # stream the response to stdout
    try:
        # Called as a plain function, so every parameter must be explicit:
        # unset ones would otherwise be typer's OptionInfo defaults.
        pull(listen=None, dial=url, ndial=ndial, names="%05d.h5",
             quiet=False, verbose=verbose, timing=timing)
    except Exception:
        kill_transfer(None, None)
        raise
