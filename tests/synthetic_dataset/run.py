"""
Participants chain p05 -> p08c on the synthetic dataset, without network or API keys (a few seconds).

    .venv/bin/python tests/synthetic_dataset/run.py                # temporary folder, deleted at the end
    .venv/bin/python tests/synthetic_dataset/run.py /path/root     # folder kept to inspect the outputs
    .venv/bin/python tests/synthetic_dataset/run.py /path/root p06b p08   # only these steps (the folder must
                                                                          # contain the previous outputs)

Steps: p05, p05b, p06, p06b, p06b_reprise, p07b, p07c, p08, p08c, p08b (publication). p07a (INPI download) is not
run: siren_inpi_brevet.csv is supplied by the generator.
p07c is simulated (part_entp_final.csv copied to part_entp_final2.csv): it chains OPS, EPO Register, Bodacc,
scanR and Sirene and assumes non-empty responses to every call. "p07c_reel" runs the real p07c: the INPI part
(XML supplied by the generator) passes, it currently stops at the first EPO Register request.
"""
import os
import shutil
import sys
import tempfile
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, HERE)

STEPS = ["p05", "p05b", "p06", "p06b", "p06b_reprise", "p07b", "p07c", "p07c_reel", "p08", "p08c", "p08b"]
DEFAULT_STEPS = [e for e in STEPS if e != "p07c_reel"]


def p07c_simulated():
    shutil.copy("part_entp_final.csv", "part_entp_final2.csv")
    print("p07c simulated: part_entp_final.csv copied to part_entp_final2.csv", flush=True)


# run
root = sys.argv[1] if len(sys.argv) > 1 else None
chosen = sys.argv[2:] or DEFAULT_STEPS
temporary = root is None
if temporary:
    root = tempfile.mkdtemp(prefix="synthetic_dataset_")
import generate
data_dir = os.path.join(root, "data")
if not os.path.exists(os.path.join(data_dir, "patent.csv")) or chosen == DEFAULT_STEPS:
    data_dir = generate.generate(root)
# before any patstat import: the modules read these variables at import time
os.environ["MOUNTED_VOLUME_TEST"] = data_dir + "/"
os.environ["INPI_PATH"] = os.path.join(data_dir, "INPI") + "/"
os.environ["PATSTAT_NO_SWIFT"] = "1"  # no Swift upload or download
os.environ["P06B_PROCESSES"] = "1"  # everything in the current process: the stubs apply
os.environ["P06B_THREADS"] = "2"
for key in ("DATAESR", "KEY_OPS_OEB", "SIRENE_API_KEY"):
    os.environ[key] = "dummy"

from patstat import (p05_create_participants_xgboost as p05, p05b_clean_participants as p05b,
                     p06_clean_participants_individuals as p06, p06b_collecteIdRef as p06b,
                     p07b_clean_participants_entp as p07b, p07c, p08_participants_final as p08,
                     p08c_family_harmonization as p08c, p08b_familles_ri_file as p08b)
import stubs
stubs.install()

functions = {"p05": p05.start_part, "p05b": p05b.get_clean_part, "p06": p06.get_clean_ind,
             "p06b": p06b.collecte, "p06b_reprise": lambda: p06b.collecte(resume=True),
             "p07b": p07b.get_clean_entp,
             "p07c": p07c_simulated,
             "p07c_reel": getattr(p07c.siren_oeb_bodacc, "__wrapped__", p07c.siren_oeb_bodacc),
             "p08": p08.part_final, "p08c": p08c.get_harmonization,
             "p08b": p08b.familles_ri_file}
code = 0
for step in [e for e in STEPS if e in chosen]:
    t = time.time()
    print(f"===== {step}", flush=True)
    try:
        functions[step]()
    except Exception:
        traceback.print_exc()
        print(f"===== ERROR {step}", flush=True)
        code = 1
        break
    print(f"===== {step} done in {time.time() - t:.1f} s", flush=True)
urls = sorted(set(stubs.CALLS))
print(f"intercepted network calls: {len(stubs.CALLS)} ({len(urls)} distinct URLs)")
print(f"outputs in {data_dir}" if not temporary else "temporary folder deleted")
if temporary:
    os.chdir(REPO_ROOT)
    shutil.rmtree(root, ignore_errors=True)
sys.exit(code)
