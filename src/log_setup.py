import logging

from config import LOG_FILE

FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"


def get_logger(name, console=False):
    # fayla yazir, loglar terminal ve Airflow task logu ucun de gorunur
    logger = logging.getLogger(name)
    if getattr(logger, "_w4_ready", False):
        return logger
    logger.setLevel(logging.INFO)
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(logging.Formatter(FORMAT))
    logger.addHandler(file_handler)
    if console:
        stream = logging.StreamHandler()
        stream.setFormatter(logging.Formatter(FORMAT))
        logger.addHandler(stream)
    logger._w4_ready = True
    return logger
