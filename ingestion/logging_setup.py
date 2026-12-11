"""Run-scoped logging without changing application/root logger configuration."""
from contextlib import contextmanager
from contextvars import ContextVar
import logging
import time

RUN_ID = ContextVar('ingestion_run_id', default='-')


class RunFilter(logging.Filter):
    def filter(self, record):
        record.run_id = RUN_ID.get()
        return True


@contextmanager
def run_logging(directory, run_id):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / 'runs').mkdir(exist_ok=True)
    logger = logging.getLogger('ingestion')
    old_level, old_propagate = logger.level, logger.propagate
    logger.setLevel(logging.INFO)
    logger.propagate = False
    formatter = logging.Formatter('%(asctime)sZ %(levelname)s run=%(run_id)s %(name)s %(message)s')
    formatter.converter = time.gmtime
    handlers = [logging.StreamHandler(), logging.FileHandler(directory / 'ingestion.log', encoding='utf-8'),
                logging.FileHandler(directory / 'runs' / f'{run_id}.log', encoding='utf-8')]
    token = RUN_ID.set(run_id)
    try:
        for handler in handlers:
            handler.setFormatter(formatter)
            handler.addFilter(RunFilter())
            logger.addHandler(handler)
        yield
    finally:
        for handler in handlers:
            logger.removeHandler(handler)
            handler.close()
        RUN_ID.reset(token)
        logger.setLevel(old_level)
        logger.propagate = old_propagate
