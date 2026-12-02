"""
Shared tools for parallel requests (IdRef API, gender, INPI, scanR, entity-fishing...).

Replaces the copies of get_logger, subset_df and res_futures that existed in p06, p06b, p07c,
p08b_outils_inpi_adress_api, entity_fishing, loading_mongo and get_doi_from_npl.
"""
import concurrent.futures
import logging
import sys
import threading

import pandas as pd

_LOGGERS = {}


def get_logger(name: str) -> logging.Logger:
    """logger by name (a single handler per logger, even when called several times)"""
    if name in _LOGGERS:
        return _LOGGERS[name]
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    if not logger.handlers:
        ch = logging.StreamHandler(sys.stdout)
        ch.setFormatter(logging.Formatter("%(asctime)s - %(threadName)s - %(levelname)s - %(message)s"))
        logger.addHandler(ch)
    _LOGGERS[name] = logger
    return logger


def subset_df(df: pd.DataFrame, part: float = 0.01) -> dict:
    """
    splits df into chunks of about part * len(df) rows (at least one row per chunk);
    returns {"df1": chunk, "df2": ...}
    """
    df = df.reset_index(drop=True)
    size = max(1, int(round(len(df) * part, 0)))
    return {f"df{k + 1}": df.iloc[i:i + size] for k, i in enumerate(range(0, len(df), size))}


def res_futures(dict_nb: dict, query, max_workers: int = 101, log: bool = False) -> pd.DataFrame:
    """
    applies query to each chunk of dict_nb in a thread pool and concatenates the results;
    a chunk in error is reported and ignored; empty DataFrame if all fail
    """
    logger = get_logger(threading.current_thread().name) if log else None
    if logger:
        logger.info("start res_futures")
    res = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="thread") as executor:
        future_to_req = {executor.submit(query, df): df for df in dict_nb.values()}
        for future in concurrent.futures.as_completed(future_to_req):
            try:
                res.append(future.result())
            except Exception as exc:
                message = f"{future_to_req[future]!r} generated an exception: {exc}"
                logger.info(message) if logger else print(message, flush=True)
    if logger:
        logger.info("end res_futures")
    return pd.concat(res) if res else pd.DataFrame()
