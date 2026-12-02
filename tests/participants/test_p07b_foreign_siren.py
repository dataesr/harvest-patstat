"""p07b: SIREN of foreign applicants kept, extrapolation by psn_id restricted to France"""
import pandas as pd

from patstat import p07b_clean_participants_entp as p07b


def test_foreign_siren_kept(tmp_path, monkeypatch):
    monkeypatch.setattr(p07b, "DATA_PATH", str(tmp_path))
    cols = dict(key_appln_nr_person=["1", "2", "3", "4"], publication_number=["p1", "p2", "p3", "p4"],
                name_source=["VOLKSWAGEN AG", "VOLKSWAGEN AG", "SOC FR", "SOC FR"],
                name_corrected=["Volkswagen AG", "Volkswagen AG", "Soc FR", "Soc FR"],
                inpadoc_family_id=["11", "12", "13", "14"], psn_id=["91", "91", "92", "92"],
                country_corrected=["DE", "DE", "FR", "FR"], siren=["853801629", "", "552081317", ""],
                siret=["", "", "", ""])
    pd.DataFrame(cols).to_csv(tmp_path / "part_entp.csv", sep="|", index=False)
    pd.DataFrame({"siren": [], "nom": [], "numpubli": []}).to_csv(tmp_path / "siren_inpi_brevet.csv", sep="|",
                                                                   index=False)
    pd.DataFrame({"psn_id": ["91", "92"]}).to_csv(tmp_path / "psn_id_valids.txt", sep="|", index=False)
    p07b.get_clean_entp()
    res = pd.read_csv(tmp_path / "part_entp_final.csv", sep="|", dtype=str,
                      keep_default_na=False).set_index("key_appln_nr_person")
    assert res.loc["1", "siren"] == "853801629"   # SIREN of a foreign company kept
    assert res.loc["2", "siren"] == ""            # no extrapolation by psn_id outside France
    assert res.loc["4", "siren"] == "552081317"   # extrapolation by psn_id in France
