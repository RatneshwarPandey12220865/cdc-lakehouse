"""Run bronze, silver and gold, once or in a loop."""

import argparse
import logging
import time

from lakehouse import bronze, gold, silver
from lakehouse.session import get_spark

log = logging.getLogger("pipeline")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--every", type=int, metavar="SECONDS", help="repeat; default is one run")
    args = parser.parse_args()

    spark = get_spark()
    while True:
        started = time.monotonic()
        for name, layer in (("bronze", bronze), ("silver", silver), ("gold", gold)):
            layer_started = time.monotonic()
            layer.run(spark)
            log.info("%s finished in %.1fs", name, time.monotonic() - layer_started)
        if not args.every:
            break
        time.sleep(max(0, args.every - (time.monotonic() - started)))
    spark.stop()


if __name__ == "__main__":
    main()
