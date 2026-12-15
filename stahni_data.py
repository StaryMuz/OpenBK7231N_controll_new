# -*- coding: utf-8 -*-
import requests
import pandas as pd
import os
import time
import io
import re
import openpyxl
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from zoneinfo import ZoneInfo
from datetime import datetime
# ====== KONFIGURAČNÍ PROMĚNNÉ ======
LIMIT_EUR = float(os.getenv("LIMIT_EUR", "13.0"))
dnes = datetime.now(ZoneInfo("Europe/Prague"))
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
HTTP_TIMEOUT = 30
# ====== KONTROLA AKTUÁLNOSTI CSV ======
def csv_je_aktualni(soubor="ceny_ote.csv"):
    if not os.path.exists(soubor):
        print(f"ℹ️ Soubor {soubor} neexistuje.")
        return False
    try:
        df = pd.read_csv(soubor, usecols=["Datum"])
        data = df["Datum"].dropna().astype(str).str.strip()
        aktualni_datum = dnes.strftime("%Y-%m-%d")
        if not data.empty and set(data) == {aktualni_datum}:
            print(f"ℹ️ CSV již obsahuje aktuální datum {aktualni_datum}.")
            return True
        print(f"ℹ️ Datum v CSV neodpovídá aktuálnímu datu {aktualni_datum}.")
        return False
    except Exception as e:
        print(f"ℹ️ CSV nelze ověřit nebo neobsahuje sloupec Datum: {e}")
        return False
# ====== FUNKCE ======
def ziskej_data_z_ote(max_pokusu=5, cekani=300):
    """
    Stáhne dnešní SPOT ceny z OTE.
    Opakuje při neúspěchu.
    """
    den = dnes.strftime("%d")
    mesic = dnes.strftime("%m")
    rok = dnes.strftime("%Y")
    url = f"https://www.ote-cr.cz/pubweb/attachments/01/{rok}/month{mesic}/day{den}/DT_15MIN_{den}_{mesic}_{rok}_CZ.xlsx"
    for pokus in range(1, max_pokusu + 1):
        try:
            print(f"⬇️ Pokus {pokus}: stahuji data z {url}")
            response = requests.get(url, timeout=HTTP_TIMEOUT)
            response.raise_for_status()
            obsah = response.content
            workbook = openpyxl.load_workbook(io.BytesIO(obsah), read_only=True, data_only=True)
            hodnota_data = workbook.active["A20"].value
            workbook.close()
            if hasattr(hodnota_data, "strftime"):
                datum_ote = hodnota_data.strftime("%Y-%m-%d")
            else:
                shoda = re.search(r"(\d{2}\.\d{2}\.\d{4})", str(hodnota_data))
                if not shoda:
                    raise ValueError(f"V buňce A20 nebylo nalezeno platné datum: {hodnota_data}")
                datum_ote = datetime.strptime(shoda.group(1), "%d.%m.%Y").strftime("%Y-%m-%d")
            df = pd.read_excel(io.BytesIO(obsah), skiprows=22, usecols="A,C", engine="openpyxl")
            df.columns = ["Ctvrthodina", "Cena (EUR/MWh)"]
            df.dropna(inplace=True)
            df["Ctvrthodina"] = pd.to_numeric(df["Ctvrthodina"], errors="coerce").fillna(0).astype(int)
            df["Cena (EUR/MWh)"] = pd.to_numeric(df["Cena (EUR/MWh)"].astype(str).str.replace(",", "."), errors="coerce")
            df = df[df["Ctvrthodina"] >= 1]
            df.insert(0, "Datum", datum_ote)
            return df
        except Exception as e:
            print(f"⚠️ Chyba: {e}")
            if pokus < max_pokusu:
                print(f"⏳ Čekám {cekani}s před dalším pokusem…")
                time.sleep(cekani)
    raise Exception("❌ Nepodařilo se stáhnout data z OTE.")
def uloz_csv(df, soubor="ceny_ote.csv"):
    tmp = soubor + ".tmp"
    df.to_csv(tmp, index=False)
    os.replace(tmp, soubor)
    print(f"💾 Data uložena do {soubor}")
def vytvor_graf(df):
    df = df.copy()
    df["Cas"] = (df["Ctvrthodina"] - 1) / 4
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(df["Cas"], df["Cena (EUR/MWh)"], marker="o")
    ax.axhline(LIMIT_EUR, linestyle="--", label=f"Limit {LIMIT_EUR} EUR/MWh")
    ax.set_xlabel("Hodina")
    ax.set_ylabel("Cena (EUR/MWh)")
    ax.set_title(f"Ceny elektřiny {dnes.strftime('%d.%m.%Y')}")
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlim(0, 23.75)
    ax.grid(True)
    ax.legend()
    buf = io.BytesIO()
    plt.tight_layout()
    plt.savefig(buf, format="png")
    buf.seek(0)
    plt.close(fig)
    return buf
def zjisti_intervaly_pod_limitem(df):
    """
    Vrátí seznam intervalů,
    kdy je cena pod limitem.
    """
    pod = df[df["Cena (EUR/MWh)"] < LIMIT_EUR]["Ctvrthodina"].tolist()
    intervaly = []
    def ctvrthodina_na_cas(index):
        start = (index - 1) * 15
        hod = start // 60
        minuty = start % 60
        return f"{hod:02d}:{minuty:02d}"
    if pod:
        start = pod[0]
        prev = pod[0]
        for i in pod[1:]:
            if i == prev + 1:
                prev = i
            else:
                intervaly.append(f"{ctvrthodina_na_cas(start)}–{ctvrthodina_na_cas(prev + 1)}")
                start = i
                prev = i
        intervaly.append(f"{ctvrthodina_na_cas(start)}–{ctvrthodina_na_cas(prev + 1)}")
    return intervaly
def odesli_telegram_text(text):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("⚠️ Telegram není nastaven – přeskočeno")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    data = {"chat_id": TELEGRAM_CHAT_ID, "text": text}
    try:
        resp = requests.post(url, data=data, timeout=HTTP_TIMEOUT)
        if resp.status_code != 200:
            print(f"⚠️ Telegram API chyba: {resp.text}")
    except Exception as e:
        print(f"⚠️ Telegram výjimka: {e}")
def odesli_telegram_graf(buf, intervaly):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("⚠️ Telegram není nastaven – přeskočeno")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto"
    popis = "Dnešní cena pod limitem v časech:\n" + "\n".join(intervaly)
    files = {"photo": ("graf.png", buf, "image/png")}
    data = {"chat_id": TELEGRAM_CHAT_ID, "caption": popis}
    try:
        resp = requests.post(url, files=files, data=data, timeout=HTTP_TIMEOUT)
        if resp.status_code != 200:
            print(f"⚠️ Telegram API chyba: {resp.text}")
    except Exception as e:
        print(f"⚠️ Telegram výjimka: {e}")
def stahni_data():
    if csv_je_aktualni():
        print("🏁 Data jsou aktuální. Není potřeba nic stahovat.")
        return
    df = ziskej_data_z_ote()
    uloz_csv(df)
    intervaly = zjisti_intervaly_pod_limitem(df)
    if intervaly:
        graf_buf = vytvor_graf(df)
        odesli_telegram_graf(graf_buf, intervaly)
    else:
        odesli_telegram_text(f"ℹ️ Dnes ({dnes.strftime('%d.%m.%Y')}) žádné ceny pod limitem.")
    print("🏁 Hotovo.")
if __name__ == "__main__":
    stahni_data()
