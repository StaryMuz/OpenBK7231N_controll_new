# -*- coding: utf-8 -*-
"""
ovladani_rele.py
- relé se řídí podle ceny příslušné řízené čtvrthodiny
- Telegram oznámení se odešle pouze při skutečné změně stavu relé
- workflow se spouští s předstihem před další hodinou
- předstih sepnutí se použije pouze při přechodu OFF → ON
- ostatní změny proběhnou na začátku příslušné čtvrthodiny
- po řízení relé se kontrolují naplánované doplňkové úlohy
"""
import os
import time
import threading
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import requests
import pandas as pd
import paho.mqtt.client as mqtt
# ====== KONFIGURACE ======
LIMIT_EUR = 13.0
CENY_SOUBOR = "ceny_ote.csv"
POSLEDNI_STAV_SOUBOR = "posledni_stav.txt"
PREDSTIH_MINUT = 10
DO_KDY_PLATI_NOVA_HODINA = 46 # do této minuty se workflow považuje za spuštěné v nové hodině
MQTT_BROKER = os.getenv("MQTT_BROKER")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER")
MQTT_PASS = os.getenv("MQTT_PASS")
MQTT_BASE = os.getenv("MQTT_BASE")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
GITHUB_REPO = os.getenv("GITHUB_REPOSITORY")
GITHUB_WORKFLOW = "ovladani_rele.yml"
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
POKUSY = 3
CEKANI_SEKUND = 120
PRAHA = ZoneInfo("Europe/Prague")
GITHUB_API = "https://api.github.com"
OTE_WORKFLOW = "stahni_data_rucne.yml"
WATCHDOG_WORKFLOW = "watchdog_ovladani_rele.yml"
# ====== HELPERS ======
def send_telegram(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram není nastaven — přeskočeno.")
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        data = {"chat_id": TELEGRAM_CHAT_ID,"text": text,"parse_mode": "HTML"}
        requests.post(url, data=data, timeout=15)
    except Exception as e:
        print(f"Telegram error [{type(e).__name__}]: {e}")
def github_headers():
    if not GITHUB_TOKEN:
        raise RuntimeError("Chybí GITHUB_TOKEN.")
    return {"Authorization": f"Bearer {GITHUB_TOKEN}","Accept": "application/vnd.github+json","X-GitHub-Api-Version": "2022-11-28"}
def github_request(method, endpoint, **kwargs):
    if not GITHUB_REPO:
        raise RuntimeError("Chybí GITHUB_REPOSITORY.")
    url = f"{GITHUB_API}/repos/{GITHUB_REPO}/{endpoint.lstrip('/')}"
    response = requests.request(method, url, headers=github_headers(), timeout=30, **kwargs)
    response.raise_for_status()
    return response
def spustit_workflow(workflow):
    print(f"Spouštím workflow {workflow}.")
    response = github_request("POST", f"actions/workflows/{workflow}/dispatches", json={"ref": "main"})
    if response.status_code == 204:
        print(f"Workflow {workflow} bylo úspěšně zařazeno ke spuštění.")
    else:
        print(f"Workflow {workflow}: GitHub API vrátilo HTTP {response.status_code}.")
def spustit_dalsi_beh():
    try:
        spustit_workflow(GITHUB_WORKFLOW)
    except Exception as e:
        print(f"Nelze spustit další workflow [{type(e).__name__}]: {e}")
def commitni_posledni_stav():
    try:
        os.system('git config --global user.name "github-actions"')
        os.system('git config --global user.email "github-actions@github.com"')
        os.system(f"git add {POSLEDNI_STAV_SOUBOR}")
        os.system('git commit -m "Aktualizace posledni_stav.txt" || echo "Žádná změna."')
        os.system('git push || echo "Nic k pushnutí."')
    except Exception as e:
        print(f"Chyba při commitování [{type(e).__name__}]: {e}")
def nacti_ceny():
    if not os.path.exists(CENY_SOUBOR):
        raise FileNotFoundError(f"Soubor {CENY_SOUBOR} nenalezen.")
    return pd.read_csv(CENY_SOUBOR)
def nacti_posledni_stav():
    if not os.path.exists(POSLEDNI_STAV_SOUBOR):
        return None
    try:
        with open(POSLEDNI_STAV_SOUBOR, "r", encoding="utf-8") as f:
            stav = f.read().strip()
            return int(stav) if stav in ("0", "1") else None
    except Exception:
        return None
def uloz_posledni_stav(stav: int):
    try:
        with open(POSLEDNI_STAV_SOUBOR, "w", encoding="utf-8") as f:
            f.write(str(stav))
    except Exception as e:
        print(f"Nelze zapsat {POSLEDNI_STAV_SOUBOR} [{type(e).__name__}]: {e}")
# ====== ŘÍZENÍ ČASU A CENY ======
def urci_rizenou_ctvrthodinu(predstih=False):
    now = datetime.now(PRAHA)
    if predstih:
        cil = now + timedelta(minutes=PREDSTIH_MINUT)
    else:
        cil = now
    return cil.hour * 4 + cil.minute // 15 + 1
def je_cena_pod_limitem(df, predstih=False):
    ctvrthodina_index = urci_rizenou_ctvrthodinu(predstih)
    row = df[df["Ctvrthodina"] == ctvrthodina_index]
    if row.empty:
        raise Exception(f"Nenalezena cena pro periodu {ctvrthodina_index}.")
    cena = float(row.iloc[0]["Cena (EUR/MWh)"])
    start_min = (ctvrthodina_index - 1) * 15
    end_min = start_min + 15
    print(f"Cena {start_min//60:02d}:{start_min%60:02d}–{end_min//60:02d}:{end_min%60:02d}: {cena:.2f} EUR/MWh")
    return cena < LIMIT_EUR, cena
def rozhodni_spusteni_cyklu():
    """
    Vyhodnotí, zda je potřeba použít předstih.
    Předstih pouze při:
    poslední stav = OFF
    následující požadovaný stav = ON
    """
    df = nacti_ceny()
    posledni_stav = nacti_posledni_stav()
    pod_limitem, cena = je_cena_pod_limitem(df, predstih=True)
    pozadovany_stav = 1 if pod_limitem else 0
    print(f"Poslední stav: {posledni_stav}")
    print(f"Požadovaný stav následující čtvrthodiny: {pozadovany_stav}")
    if posledni_stav == 0 and pozadovany_stav == 1:
        print("Detekován přechod OFF → ON, použije se předstih.")
        return True
    print("Předstih není potřeba.")
    return False
# ====== MQTT ======
class MqttRelaisController:
    def __init__(self, broker, port, username, password, base_topic):
        self.broker = broker
        self.port = port
        self.username = username
        self.password = password
        self.base = base_topic.rstrip("/")
        self.topic_set = f"{self.base}/2/set"
        self.topic_get = f"{self.base}/2/get"
        self._lock = threading.Lock()
        self._last_payload = None
        self._confirm_event = threading.Event()
        self._connected_event = threading.Event()
        self.client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
        self.client.username_pw_set(self.username, self.password)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"MQTT připojeno {self.broker}:{self.port}")
            client.subscribe(self.topic_get)
            self._connected_event.set()
        else:
            print(f"MQTT chyba reason_code={reason_code}")
    def _on_disconnect(self, client, userdata, reason_code, properties, reason_string):
        print("MQTT odpojeno")
        self._connected_event.clear()
    def _on_message(self, client, userdata, msg):
        if msg.retain:
            print("Ignoruji retained zprávu.")
            return
        payload = msg.payload.decode(errors="ignore").strip()
        print(f"MQTT {msg.topic}: {payload}")
        if payload in ("1", "0"):
            with self._lock:
                self._last_payload = payload
                self._confirm_event.set()
    def connect(self, timeout=10):
        print(f"MQTT connect na {self.broker}:{self.port}")
        self.client.connect(self.broker, self.port, keepalive=60)
        self.client.loop_start()
        if not self._connected_event.wait(timeout):
            raise TimeoutError("MQTT broker nepotvrdil připojení.")
    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()
    def publish_and_wait_confirmation(self, desired_state, timeout_seconds):
        with self._lock:
            self._last_payload = None
        self._confirm_event.clear()
        print(f"Publikuji {desired_state} na {self.topic_set}")
        self.client.publish(self.topic_set, desired_state)
        if not self._confirm_event.wait(timeout_seconds):
            print("Timeout — žádné potvrzení.")
            return False
        with self._lock:
            return self._last_payload == desired_state
# ====== HLAVNÍ LOGIKA ======
def main_cycle(predstih=False):
    ctl = None
    try:
        df = nacti_ceny()
        pod_limitem, cena = je_cena_pod_limitem(df, predstih)
        desired_payload = "1" if pod_limitem else "0"
        desired_payload_int = int(desired_payload)
        posledni_stav = nacti_posledni_stav()
        print(f"Poslední známý stav: {posledni_stav}")
        print(f"Požadovaný stav relé: {desired_payload}")
        akce_text = "zapnuto" if desired_payload == "1" else "vypnuto"
        ctl = MqttRelaisController(MQTT_BROKER, MQTT_PORT, MQTT_USER, MQTT_PASS, MQTT_BASE)
        ctl.connect(timeout=15)
        success = False
        for pokus in range(1, POKUSY + 1):
            print(f"--- Pokus {pokus}/{POKUSY} ---")
            if ctl.publish_and_wait_confirmation(desired_payload, CEKANI_SEKUND):
                success = True
                cas = datetime.now(PRAHA).strftime("%H:%M")
                if posledni_stav != desired_payload_int:
                    send_telegram(f"<b>Relé {akce_text}</b> ({cas}).")
                else:
                    print("Stav se nezměnil – Telegram se neposílá.")
                uloz_posledni_stav(desired_payload_int)
                break
            print(f"Nepotvrzeno, pokus {pokus}")
        if not success:
            cas = datetime.now(PRAHA).strftime("%H:%M")
            send_telegram(f"<b>Relé nereaguje</b> ({cas}).")
    except Exception as e:
        print(f"Chyba [{type(e).__name__}]: {e}")
        send_telegram(f"Chyba v ovladani_rele.py [{type(e).__name__}]: {e}")
    finally:
        if ctl:
            try:
                ctl.disconnect()
            except Exception:
                pass
# ====== DOPLŇKOVÉ ÚLOHY GITHUB ACTIONS ======
def cilova_ctvrthodina(predstih=False):
    cil = datetime.now(PRAHA)
    if predstih:
        cil += timedelta(minutes=PREDSTIH_MINUT)
    minuta = (cil.minute // 15) * 15
    return cil.replace(minute=minuta, second=0, microsecond=0)
def zkontroluj_watchdog():
    print(f"Kontroluji, zda běží workflow {WATCHDOG_WORKFLOW}.")
    response = github_request("GET", f"actions/workflows/{WATCHDOG_WORKFLOW}/runs", params={"per_page": 100})
    behy = response.json().get("workflow_runs", [])
    aktivni = [beh for beh in behy if beh.get("status") != "completed"]
    if aktivni:
        print(f"Watchdog již běží nebo čeká ve frontě ({len(aktivni)} běhů) – nový nespouštím.")
        for beh in aktivni[:5]:
            print(f"Watchdog run {beh.get('id')}: status={beh.get('status')}.")
        return
    print("Nebyl nalezen žádný aktivní běh watchdogu.")
    spustit_workflow(WATCHDOG_WORKFLOW)
def stahni_ote():
    print("Spouštím workflow pro kontrolu a případné stažení nových dat OTE.")
    spustit_workflow(OTE_WORKFLOW)
def uklid_historii_actions():
    print("Začíná týdenní čištění historie GitHub Actions.")
    ted = datetime.now(timezone.utc)
    hranice = ted - timedelta(days=7)
    vsechny_behy = []
    strana = 1
    while True:
        response = github_request("GET", "actions/runs", params={"per_page": 100, "page": strana})
        behy = response.json().get("workflow_runs", [])
        vsechny_behy.extend(behy)
        if len(behy) < 100:
            break
        strana += 1
    print(f"Načteno {len(vsechny_behy)} běhů workflow.")
    zaseknute = []
    for beh in vsechny_behy:
        vytvoreno = datetime.fromisoformat(beh["created_at"].replace("Z", "+00:00"))
        if beh.get("status") != "completed" and vytvoreno < hranice:
            zaseknute.append(beh)
    for beh in zaseknute:
        run_id = beh["id"]
        print(f"Ruším starý nedokončený běh {run_id} ({beh.get('name')}).")
        try:
            github_request("POST", f"actions/runs/{run_id}/cancel")
            time.sleep(1)
            github_request("DELETE", f"actions/runs/{run_id}")
            print(f"Starý nedokončený běh {run_id} byl odstraněn.")
        except Exception as e:
            print(f"Nelze zrušit nebo odstranit běh {run_id} [{type(e).__name__}]: {e}")
    skupiny = {}
    for beh in vsechny_behy:
        skupiny.setdefault(beh.get("path", ""), []).append(beh)
    ke_smazani = []
    for cesta, behy in skupiny.items():
        serazene = sorted(behy, key=lambda x: x.get("created_at", ""), reverse=True)
        for beh in serazene[10:]:
            if beh.get("status") != "completed":
                continue
            vytvoreno = datetime.fromisoformat(beh["created_at"].replace("Z", "+00:00"))
            if vytvoreno < hranice:
                ke_smazani.append(beh)
    for beh in ke_smazani:
        run_id = beh["id"]
        print(f"Mažu dokončený běh starší 7 dní: {run_id} ({beh.get('name')}).")
        try:
            github_request("DELETE", f"actions/runs/{run_id}")
            print(f"Běh {run_id} byl odstraněn.")
        except Exception as e:
            print(f"Nelze odstranit běh {run_id} [{type(e).__name__}]: {e}")
    print(f"Čištění dokončeno. Starých nedokončených běhů k odstranění: {len(zaseknute)}; dokončených běhů k odstranění: {len(ke_smazani)}.")
def proved_doplnkove_ukoly(cil):
    print(f"Kontrola doplňkových úloh po řízení relé pro čtvrthodinu {cil.strftime('%d.%m.%Y %H:%M')}.")
    provedena_uloha = False
    if cil.minute == 30 and cil.hour in (0, 3):
        provedena_uloha = True
        try:
            stahni_ote()
        except Exception as e:
            print(f"Chyba při spouštění OTE workflow [{type(e).__name__}]: {e}")
    if cil.minute == 30 and cil.hour in (1, 7, 13, 19):
        provedena_uloha = True
        try:
            zkontroluj_watchdog()
        except Exception as e:
            print(f"Chyba při kontrole watchdogu [{type(e).__name__}]: {e}")
    cil_utc = cil.astimezone(timezone.utc)
    if cil_utc.weekday() == 6 and cil_utc.hour == 3 and cil_utc.minute == 0:
        provedena_uloha = True
        try:
            uklid_historii_actions()
        except Exception as e:
            print(f"Chyba při týdenním čištění Actions [{type(e).__name__}]: {e}")
    if not provedena_uloha:
        print("Pro tuto čtvrthodinu není naplánována žádná doplňková úloha.")
def proved_cyklus(predstih=False):
    cil = cilova_ctvrthodina(predstih)
    main_cycle(predstih=predstih)
    proved_doplnkove_ukoly(cil)
# ====== ČASOVÉ FUNKCE ======
def cekej_do_casoveho_bodu(target_dt):
    while True:
        now = datetime.now(PRAHA)
        delta = (target_dt - now).total_seconds()
        if delta <= 0:
            break
        if delta > 240:
            time.sleep(30)
        elif delta > 60:
            time.sleep(10)
        else:
            time.sleep(1)
def dalsi_ctvrthodina(now=None):
    if now is None:
        now = datetime.now(PRAHA)
    minuta = ((now.minute // 15) + 1) * 15
    if minuta >= 60:
        return (now + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    return now.replace(minute=minuta, second=0, microsecond=0)
def dalsi_cela_hodina(now=None):
    if now is None:
        now = datetime.now(PRAHA)
    return (now + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
# ====== START PROGRAMU ======
if __name__ == "__main__":
    now = datetime.now(PRAHA)
    if now.minute <= DO_KDY_PLATI_NOVA_HODINA:
        print("Workflow spuštěn v nové hodině – první cyklus se spustí ihned.")
        proved_cyklus(predstih=False)
    else:
        next_quarter = dalsi_ctvrthodina(now)
        rozhodovaci_cas = next_quarter - timedelta(minutes=PREDSTIH_MINUT)
        if now < rozhodovaci_cas:
            print(f"Čekám do rozhodovacího času {rozhodovaci_cas.strftime('%H:%M:%S')}")
            cekej_do_casoveho_bodu(rozhodovaci_cas)
            if rozhodni_spusteni_cyklu():
                print("První cyklus spuštěn s předstihem.")
                proved_cyklus(predstih=True)
            else:
                print("Předstih není potřeba, čekám na začátek čtvrthodiny.")
                cekej_do_casoveho_bodu(next_quarter)
                proved_cyklus(predstih=False)
        else:
            print("Jsme mezi rozhodovacím časem a začátkem čtvrthodiny.")
            if rozhodni_spusteni_cyklu():
                print("OFF → ON potvrzeno, spouštím ihned.")
                proved_cyklus(predstih=False)
            else:
                print("Předstih není potřeba, čekám na začátek čtvrthodiny.")
                cekej_do_casoveho_bodu(next_quarter)
                proved_cyklus(predstih=False)
    # ====== DALŠÍ CYKLY V HODINĚ ======
    while True:
        now = datetime.now(PRAHA)
        next_cycle = dalsi_ctvrthodina(now)
        if next_cycle.hour != now.hour:
            break
        rozhodovaci_cas = next_cycle - timedelta(minutes=PREDSTIH_MINUT)
        print(f"Čekám na rozhodnutí před cyklem {next_cycle.strftime('%H:%M:%S')}")
        cekej_do_casoveho_bodu(rozhodovaci_cas)
        if rozhodni_spusteni_cyklu():
            print("Cyklus spuštěn s předstihem.")
            proved_cyklus(predstih=True)
        else:
            print(f"Čekám na začátek čtvrthodiny {next_cycle.strftime('%H:%M:%S')}")
            cekej_do_casoveho_bodu(next_cycle)
            proved_cyklus(predstih=False)
    # ====== SPUŠTĚNÍ DALŠÍHO WORKFLOW ======
    now = datetime.now(PRAHA)
    commitni_posledni_stav()
    trigger_time = dalsi_cela_hodina(now) - timedelta(minutes=12)
    print(f"Čekám do spuštění dalšího workflow {trigger_time.strftime('%H:%M:%S')}")
    cekej_do_casoveho_bodu(trigger_time)
    spustit_dalsi_beh()
