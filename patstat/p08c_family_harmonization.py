"""
Harmonization of participants within DOCDB families: entry point of the p08c step.

The code is in the patstat.participants package (see patstat/participants/harmonization.py for the
full description of the rules); this module re-exports its names for the existing scripts
(h.harmonize, h.normalize_pm, h.CORRECTIONS_SHEET...).
"""
import os

import pandas as pd

from patstat import dtypes_patstat_declaration as types
from patstat.participants.columns import *  # noqa: F401,F403
from patstat.participants.corrections import *  # noqa: F401,F403
from patstat.participants.harmonization import *  # noqa: F401,F403
from patstat.participants.harmonization import (ADDITIONAL_CORRECTIONS_PATH, CORRECTIONS_PATH, DATA_PATH,
                                                SIRENE_PATH, correction_paths, write_outputs, harmonize,
                                                download_corrections, download_sirene, sirene_path)
from patstat.participants.formatting import *  # noqa: F401,F403
from patstat.participants.names import *  # noqa: F401,F403
from patstat.participants.paysage import *  # noqa: F401,F403
from patstat.participants.propagation import *  # noqa: F401,F403
from patstat.participants.reference import *  # noqa: F401,F403
from patstat.participants.clustering import *  # noqa: F401,F403
from patstat.participants.similarity import *  # noqa: F401,F403
from patstat.participants.sirene import *  # noqa: F401,F403
# private names used by the checking scripts
from patstat.participants.corrections import _manual  # noqa: F401
from patstat.participants.names import _ascii, _base  # noqa: F401


def get_harmonization():
    """p08c step of the pipeline: part_p08.csv -> part_p08_harmonise.csv (format of part_p08_dwnld.csv, harmonized
    names), part_p08_harmonise_complet.csv (working columns) and conflict files"""
    os.chdir(DATA_PATH)
    # after publication (correctp08b), part_p08.csv already contains the harmonization: start again from the original
    input_file = "part_p08_avant_harmonisation.csv"
    if not os.path.exists(os.path.join(DATA_PATH, input_file)):
        input_file = "part_p08.csv"
    print(f"reading {input_file}", flush=True)
    download_corrections()
    download_sirene()
    part = pd.read_csv(os.path.join(DATA_PATH, input_file), sep="|", encoding="utf-8", engine="python",
                       dtype=types.partfin_types)
    part_harmo, family_conflicts, global_conflicts = harmonize(part, os.path.join(DATA_PATH, "dump_paysage.txt"),
                                                               correction_paths(),
                                                               sirene_path())
    print("writing the output files", flush=True)
    write_outputs(part_harmo, family_conflicts, global_conflicts)
    if "manual_gaps" in part_harmo.attrs:
        part_harmo.attrs["manual_gaps"].to_csv(os.path.join(DATA_PATH, "manual_gaps_clusters.csv"), sep="|",
                                               encoding="utf-8", index=False)
    if "manual_empty" in part_harmo.attrs:
        part_harmo.attrs["manual_empty"].to_csv(os.path.join(DATA_PATH, "ids_removed_manual_empty.csv"), sep="|",
                                                encoding="utf-8", index=False)
    if "excluded_rows" in part_harmo.attrs:
        part_harmo.attrs["excluded_rows"].to_csv(os.path.join(DATA_PATH, "excluded_rows.csv"), sep="|",
                                                 encoding="utf-8", index=False)
    from utils import swift  # local import: the library stays usable without Swift
    for file in ["part_p08_harmonise.csv", "conflits_ids_famille.csv", "conflits_ids_globaux.csv",
                 "ids_removed_manual_empty.csv"]:
        swift.upload_object("patstat", file)
    return part_harmo, family_conflicts, global_conflicts
