"""
Synthetic healthcare data generator (simulates an on-prem hospital EDW / SQL Server source).

Produces CSV extracts the way an on-prem system typically lands them:
  patients, providers, encounters, claims, clinical_notes, diagnosis_free_text

Deliberately injects REAL-WORLD problems so the AI layers have something to do:
  - DQ issues: null member IDs, negative / outlier billed amounts, future service dates, duplicates
  - PHI leaking into free-text clinical notes (names, phone, SSN-like, MRN, email)
  - Messy diagnosis descriptions that must be mapped to ICD-10 codes
  - Schema drift: batch 2 adds `telehealth_flag` and renames `billed_amt` -> `billed_amount`

All data is FAKE. No real patients. (For bigger realistic data, swap in Synthea: https://synthea.mitre.org)
Usage:  python data_generator/generate_synthetic_ehr.py --out landing --patients 2000 --seed 42
"""
import argparse
import os
import random
from datetime import date, timedelta

import numpy as np
import pandas as pd

FIRST = ["James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
         "Priya", "Arjun", "Wei", "Mei", "Carlos", "Sofia", "Ahmed", "Fatima", "Olu", "Grace"]
LAST = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Patel", "Sharma",
        "Chen", "Nguyen", "Rodriguez", "Martinez", "Khan", "Okafor", "Wilson", "Anderson", "Thomas", "Lee"]
STATES = ["CT", "NY", "MA", "NJ", "RI"]
SPECIALTIES = ["Cardiology", "Endocrinology", "Family Medicine", "Orthopedics", "Pulmonology", "Emergency Medicine"]
PAYERS = ["Aetna", "Anthem", "Cigna", "UnitedHealthcare", "Medicare", "Medicaid"]
ENC_TYPES = ["Outpatient", "Inpatient", "Emergency", "Telehealth"]

# Reference ICD-10 subset (this is the "existing" dim_diagnosis in the EDW)
ICD10 = {
    "E11.9": "Type 2 diabetes mellitus without complications",
    "I10": "Essential (primary) hypertension",
    "J45.909": "Unspecified asthma, uncomplicated",
    "I25.10": "Atherosclerotic heart disease of native coronary artery",
    "J44.9": "Chronic obstructive pulmonary disease, unspecified",
    "M54.5": "Low back pain",
    "N18.3": "Chronic kidney disease, stage 3",
    "F32.9": "Major depressive disorder, single episode, unspecified",
    "E78.5": "Hyperlipidemia, unspecified",
    "J18.9": "Pneumonia, unspecified organism",
}
# How clinicians/front-desk actually type them (messy free text -> needs AI mapping)
MESSY_DX = {
    "E11.9": ["T2DM", "type II diabetes", "diabetes mellitus type 2", "DM2 no complications", "adult onset diabetes"],
    "I10": ["HTN", "high blood pressure", "hypertension essential", "elevated BP chronic"],
    "J45.909": ["asthma", "asthma unspecified", "reactive airway dz"],
    "I25.10": ["CAD", "coronary artery disease", "ASHD native vessel"],
    "J44.9": ["COPD", "chronic obstructive lung disease", "emphysema/chronic bronchitis"],
    "M54.5": ["LBP", "lower back pain", "lumbago"],
    "N18.3": ["CKD 3", "chronic kidney disease stage III", "renal insufficiency stg 3"],
    "F32.9": ["depression", "MDD", "major depression single episode"],
    "E78.5": ["high cholesterol", "HLD", "hyperlipidemia"],
    "J18.9": ["pneumonia", "PNA", "community acquired pneumonia unsp"],
}
# Phrasing that only shows up in NEW data (new residents / new EHR template) -> never seen in history
UNSEEN_DX = {
    "E11.9": ["sugar diabetes", "NIDDM"], "I10": ["BP high", "pressure elevated"], "J45.909": ["wheezing, inhaler use"],
    "I25.10": ["heart blockage"], "J44.9": ["smoker's lung"], "M54.5": ["back ache"], "N18.3": ["weak kidneys"],
    "F32.9": ["low mood, sad"], "E78.5": ["lipids elevated"], "J18.9": ["chest infection"],
}
CPT_COST = {"99213": 120, "99214": 180, "99285": 900, "93000": 60, "71046": 150, "80053": 45, "99223": 1400}


def rand_date(start: date, end: date) -> date:
    return start + timedelta(days=random.randint(0, (end - start).days))


PREFIX = ["", "", "", "h/o ", "pt w/ ", "f/u ", "chronic ", "eval for ", "known "]
SUFFIX = ["", "", "", " - stable", ", uncontrolled", " f/u", " flare", " ?", " per pt"]


def noisify(t: str) -> str:
    """Real clinician typing: prefixes/suffixes, random typos, odd casing."""
    t = random.choice(PREFIX) + t + random.choice(SUFFIX)
    if random.random() < 0.35 and len(t) > 4:          # typo: drop or swap a character
        i = random.randint(1, len(t) - 2)
        t = t[:i] + t[i + 1:] if random.random() < 0.5 else t[:i] + t[i + 1] + t[i] + t[i + 2:]
    return t.upper() if random.random() < 0.15 else t


def phone():
    return f"({random.randint(200, 989)}) {random.randint(200, 999)}-{random.randint(1000, 9999)}"


def build(n_patients: int, seed: int):
    random.seed(seed)
    np.random.seed(seed)

    patients = []
    for i in range(n_patients):
        fn, ln = random.choice(FIRST), random.choice(LAST)
        patients.append({
            "patient_id": f"P{100000 + i}",
            "mrn": f"MRN{random.randint(1000000, 9999999)}",
            "first_name": fn,
            "last_name": ln,
            "dob": rand_date(date(1940, 1, 1), date(2015, 12, 31)).isoformat(),
            "gender": random.choice(["M", "F"]),
            "zip": f"0{random.randint(6000, 6999)}",
            "state": random.choice(STATES),
            "payer": random.choice(PAYERS),
            "member_id": f"M{random.randint(10**8, 10**9 - 1)}",
            "phone": phone(),
            "last_updated": "2026-01-01",
        })
    patients = pd.DataFrame(patients)

    providers = pd.DataFrame([{
        "provider_id": f"D{2000 + i}",
        "npi": str(random.randint(10**9, 10**10 - 1)),
        "provider_name": f"Dr. {random.choice(FIRST)} {random.choice(LAST)}",
        "specialty": random.choice(SPECIALTIES),
        "facility": random.choice(["Hartford General", "Yale Valley Med", "Storrs Community", "Bridgeport Health"]),
    } for i in range(80)])

    encounters, claims, notes = [], [], []
    enc_id = 500000
    for _, p in patients.iterrows():
        for _ in range(random.randint(1, 5)):
            enc_id += 1
            dx_code = random.choice(list(ICD10))
            prov = providers.sample(1).iloc[0]
            svc_date = rand_date(date(2025, 1, 1), date(2026, 10, 31))
            pool = UNSEEN_DX[dx_code] if (svc_date >= date(2026, 9, 1) and random.random() < 0.4) else MESSY_DX[dx_code]
            dx_text = noisify(random.choice(pool))
            etype = random.choice(ENC_TYPES)
            cpt = random.choice(list(CPT_COST))
            billed = round(CPT_COST[cpt] * np.random.lognormal(0, 0.25), 2)
            encounters.append({
                "encounter_id": f"E{enc_id}", "patient_id": p.patient_id, "provider_id": prov.provider_id,
                "encounter_type": etype, "service_date": svc_date.isoformat(),
                "discharge_date": (svc_date + timedelta(days=random.randint(1, 7))).isoformat() if etype == "Inpatient" else svc_date.isoformat(),
                "diagnosis_text": dx_text, "true_icd10": dx_code,  # true code kept only to evaluate the AI mapper
            })
            allowed = round(billed * random.uniform(0.4, 0.9), 2)
            # Denials are driven by real-world-like signals so the ML model has something to learn
            p_den = 0.05 + 0.15 * (p.payer in ("Medicaid", "Cigna")) + 0.20 * (cpt in ("99285", "99223")) \
                + 0.10 * (etype == "Emergency") + 0.15 * (billed > CPT_COST[cpt] * 1.3)
            p_den = min(p_den, 0.85)
            status = np.random.choice(["PAID", "DENIED", "PENDING"], p=[0.93 - p_den, p_den, 0.07])
            claims.append({
                "claim_id": f"C{enc_id}", "encounter_id": f"E{enc_id}", "patient_id": p.patient_id,
                "member_id": p.member_id, "payer": p.payer, "cpt_code": cpt, "icd10_code": dx_code,
                "billed_amt": billed, "allowed_amt": allowed if status == "PAID" else 0.0,
                "claim_status": status, "submitted_date": (svc_date + timedelta(days=random.randint(1, 20))).isoformat(),
            })
            # Clinical note with PHI leaking into free text (very common in real EHR exports)
            note = (f"Pt {p.first_name} {p.last_name} (MRN {p.mrn}) seen on {svc_date} for {dx_text}. "
                    f"Vitals stable. Plan: continue current meds, follow up 4 weeks. ")
            r = random.random()
            if r < 0.3:
                note += f"Pt can be reached at {p.phone}. "
            if r < 0.1:
                note += f"SSN on file {random.randint(100,899)}-{random.randint(10,99)}-{random.randint(1000,9999)}. "
            if r > 0.85:
                note += f"Daughter email {p.first_name.lower()}.{p.last_name.lower()}@example.com. "
            notes.append({"note_id": f"N{enc_id}", "encounter_id": f"E{enc_id}", "patient_id": p.patient_id,
                          "author_provider_id": prov.provider_id, "note_text": note, "note_date": svc_date.isoformat()})

    encounters, claims, notes = pd.DataFrame(encounters), pd.DataFrame(claims), pd.DataFrame(notes)

    # ---------- Inject DQ issues ----------
    idx = claims.sample(frac=0.01, random_state=seed).index
    claims.loc[idx, "member_id"] = None                                   # missing member id
    idx = claims.sample(frac=0.005, random_state=seed + 1).index
    claims.loc[idx, "billed_amt"] = -claims.loc[idx, "billed_amt"]        # negative billed
    idx = claims.sample(frac=0.005, random_state=seed + 2).index
    claims.loc[idx, "billed_amt"] = claims.loc[idx, "billed_amt"] * 40    # extreme outliers (possible fraud/upcoding)
    idx = claims.sample(frac=0.005, random_state=seed + 3).index
    claims.loc[idx, "submitted_date"] = "2027-12-31"                      # future date
    claims = pd.concat([claims, claims.sample(frac=0.01, random_state=seed + 4)])  # duplicates

    return patients, providers, encounters, claims, notes


def make_drift_batch(claims: pd.DataFrame) -> pd.DataFrame:
    """Batch 2 from the source system after an upstream app upgrade: new column + renamed column."""
    b2 = claims.sample(frac=0.1, random_state=7).copy()
    b2["claim_id"] = b2["claim_id"].str.replace("C", "C9", regex=False)
    b2 = b2.rename(columns={"billed_amt": "billed_amount"})
    b2["telehealth_flag"] = np.random.choice(["Y", "N"], size=len(b2), p=[0.3, 0.7])
    return b2


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="landing")
    ap.add_argument("--patients", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()

    patients, providers, encounters, claims, notes = build(a.patients, a.seed)
    b1 = os.path.join(a.out, "batch_2026_11_01")
    b2 = os.path.join(a.out, "batch_2026_11_02")
    for d in (b1, b2):
        os.makedirs(d, exist_ok=True)
    patients.to_csv(f"{b1}/patients.csv", index=False)
    providers.to_csv(f"{b1}/providers.csv", index=False)
    encounters.to_csv(f"{b1}/encounters.csv", index=False)
    claims.to_csv(f"{b1}/claims.csv", index=False)
    notes.to_csv(f"{b1}/clinical_notes.csv", index=False)
    pd.DataFrame([{"icd10_code": k, "icd10_description": v} for k, v in ICD10.items()]).to_csv(
        f"{b1}/ref_icd10.csv", index=False)
    make_drift_batch(claims).to_csv(f"{b2}/claims.csv", index=False)

    print(f"patients={len(patients)} providers={len(providers)} encounters={len(encounters)} "
          f"claims={len(claims)} notes={len(notes)} -> {a.out}/")


if __name__ == "__main__":
    main()
