import logging
import argparse
from pipeline import ingest, transform, model

STAGES = {
    "ingest": ingest.run,
    "transform": transform.run,
    "model": model.run,
}

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", choices=STAGES.keys(), default=None)
    args = parser.parse_args()

    if args.stage:
        STAGES[args.stage]()
    else:
        for run in STAGES.values():
            run()